//! Point d'entrée de l'IHM Dioxus desktop.
//!
//! Fonctions :
//! - fn `main` — construit le head HTML (fonts + CSS + patches JS focus/splitter) et lance la fenêtre
//! - fn `App` — composant racine : charge la config persistée, détecte un socket worker actif (écran Resume), route vers l'écran courant selon `AppScreen`
#![forbid(unsafe_code)]
#![deny(dead_code)]
#![deny(clippy::all)]
#![deny(clippy::pedantic)]
#![deny(clippy::nursery)]
// Le derive `Props` de Dioxus 0.7 génère un enum vide pour chaque composant sans prop
#![allow(clippy::empty_enums)]

mod config;
mod screens;
mod state;
mod theme;
mod worker_client;

use dioxus::prelude::*;

use screens::{
    analysis::AnalysisScreen, import::ImportScreen, preview::PreviewScreen, resume::ResumeScreen,
    setup::SetupScreen, strategy::StrategyScreen,
};
use state::{AppScreen, AppState};

#[allow(clippy::too_many_lines)]
fn main() {
    let fonts_link = r#"<link rel="preconnect" href="https://fonts.googleapis.com">
<link rel="preconnect" href="https://fonts.gstatic.com" crossorigin>
<link href="https://fonts.googleapis.com/css2?family=Inter:wght@400;500;600;700&family=JetBrains+Mono:wght@400;500;600&display=swap" rel="stylesheet">"#;

    // JS patches injected at startup:
    // 1. Focus patch: webkit2gtk doesn't route keyboard focus on mousedown for form elements.
    // 2. Splitter drag: resize panes by dragging .splitter handles (JS-only, no Rust re-render).
    let head = format!(
        "{fonts_link}\n\
<style>{css}</style>\n\
<script>\n\
document.addEventListener('DOMContentLoaded', function () {{\n\
    var drag = null;\n\
    document.addEventListener('mousedown', function (e) {{\n\
        var el = e.target;\n\
        if (el.tagName === 'INPUT' || el.tagName === 'TEXTAREA') {{\n\
            setTimeout(function () {{ el.focus(); }}, 0);\n\
        }}\n\
        if (el.classList.contains('splitter')) {{\n\
            var next = el.nextElementSibling;\n\
            var prev = el.previousElementSibling;\n\
            var isLeft = next && next.classList.contains('fluid');\n\
            var pane = isLeft ? prev : next;\n\
            if (!pane) return;\n\
            drag = {{ splitter: el, pane: pane, isLeft: isLeft,\n\
                      startX: e.clientX, startW: pane.getBoundingClientRect().width }};\n\
            el.classList.add('dragging');\n\
            document.body.classList.add('dragging-col');\n\
            e.preventDefault();\n\
        }}\n\
    }}, true);\n\
    document.addEventListener('mousemove', function (e) {{\n\
        if (!drag) return;\n\
        var delta = e.clientX - drag.startX;\n\
        var newW = Math.max(160, drag.startW + (drag.isLeft ? delta : -delta));\n\
        drag.pane.style.flexBasis = newW + 'px';\n\
        drag.pane.style.minWidth = '0';\n\
    }});\n\
    document.addEventListener('mouseup', function () {{\n\
        if (!drag) return;\n\
        drag.splitter.classList.remove('dragging');\n\
        document.body.classList.remove('dragging-col');\n\
        drag = null;\n\
    }});\n\
}});\n\
</script>",
        fonts_link = fonts_link,
        css = theme::design_css(),
    );

    dioxus::LaunchBuilder::new()
        .with_cfg(
            dioxus::desktop::Config::new()
                .with_custom_head(head)
                .with_window(
                    dioxus::desktop::WindowBuilder::new()
                        .with_title("json2sql")
                        .with_inner_size(dioxus::desktop::LogicalSize::new(1280.0_f64, 800.0_f64))
                        .with_resizable(true),
                ),
        )
        .launch(App);
}

#[component]
fn App() -> Element {
    // Global state — one Signal shared across all screens via props.
    // Load persisted config from ~/.config/json2sql/last_project.toml on first mount.
    let mut state: Signal<AppState> = use_signal(|| {
        let mut s = AppState::default();
        if let Some(cfg) = crate::config::load() {
            cfg.apply_to(&mut s.project);
        }
        // The TOML of the last project, as a document (#217 U2). Gone or broken: dropped, rather than shown unapplied.
        if let Some(path) = s.project.schema_config.clone() {
            match crate::state::read_toml_doc(&path) {
                Ok(doc) => s.project.toml_doc = doc,
                Err(e) => {
                    eprintln!(
                        "json2sql-ui: schema config '{}' not loaded: {e}",
                        path.display()
                    );
                    s.project.schema_config = None;
                }
            }
        }
        s
    });

    // Detect any active worker socket left over from a previous session.
    // If found, navigate to the Resume screen; orphan socket files are deleted.
    use_coroutine(move |_: UnboundedReceiver<()>| async move {
        if let Some(path) = crate::worker_client::find_active_socket().await {
            let mut s = state.write();
            s.resume_socket = Some(path);
            s.screen = AppScreen::Resume;
        }
    });

    let screen = state.read().screen.clone();

    // rsx! macro expansion triggers a disallowed_methods false positive (no unwrap() below) —
    // scoped to this block only, so a real unwrap() in the state/coroutine logic above still errors.
    #[allow(clippy::disallowed_methods)]
    {
        rsx! {
            div { style: "background:var(--bg);color:var(--fg);height:100vh;overflow:hidden;",
                match screen {
                    AppScreen::Setup    => rsx! { SetupScreen    { state } },
                    AppScreen::Analysis => rsx! { AnalysisScreen { state } },
                    AppScreen::Strategy => rsx! { StrategyScreen { state } },
                    AppScreen::Preview  => rsx! { PreviewScreen  { state } },
                    AppScreen::Import   => rsx! { ImportScreen   { state } },
                    AppScreen::Resume   => rsx! { ResumeScreen   { state } },
                }
            }
        }
    }
}
