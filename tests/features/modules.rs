use super::*;

fn start_worker(dir: &TempDir) -> Twin {
    Twin::start(
        &["--worker", dir.path().join("app.mjs").to_str().unwrap()],
        &[],
    )
}

#[test]
fn discovers_nested_reexports_side_effects_and_cycles() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::create_dir(root.join("lib")).unwrap();
    fs::write(
        root.join("app.mjs"),
        r#"
        // import './line.js'
        /* export * from "./comment.js" */
        const str = "import './string.js'";
        const template = `a ${`nested`} export * from './template.js'`;
        const pattern = /import '.\/missing.js'/;
        import /* side effect */ './init.js'
        import {
            greet as message,
            marker
        } from
           "./lib/index.mjs"
        import * as lib from './lib/./index.mjs';
        import {WorkerEntrypoint} from 'cloudflare:workers';
        export function suffix() { return "!"; }
        export default {
            fetch() {
                return Response.json([
                    message(), lib.marker, marker, globalThis.loads, import.meta.main,
                    typeof WorkerEntrypoint
                ]);
            }
        };
        "#,
    )
    .unwrap();
    fs::write(
        root.join("init.js"),
        "globalThis.loads = (globalThis.loads ?? 0) + 1;",
    )
    .unwrap();
    fs::write(
        root.join("lib/index.mjs"),
        "export {default as greet} from './message.js'; export * from './marker.mjs';",
    )
    .unwrap();
    fs::write(
        root.join("lib/message.js"),
        "import {suffix} from '../app.mjs'; import '../init.js'; export default () => 'hola' + suffix();",
    ).unwrap();
    fs::write(root.join("lib/marker.mjs"), "export const marker = 17;").unwrap();
    let t = start_worker(&dir);
    let response: Value = send(t.request(Method::GET, "/"), 200).json().unwrap();
    assert_eq!(response, json!(["hola!", 17, 17, 1, true, "function"]));
}

#[test]
fn discovers_commonjs_text_json_binary_and_wasm() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::write(
        root.join("app.mjs"),
        r#"
        import greet from './greet.cjs';
        import config from './config.json' with {type:'json'};
        import text from './message.txt';
        import html from './index.html';
        import sql from './query.sql';
        import data from './bytes.bin';
        import wasm from './empty.wasm?module';
        export default {
            fetch() {
                return Response.json([
                    greet(config.name), text, html, sql,
                    data instanceof ArrayBuffer, [...new Uint8Array(data)],
                    new WebAssembly.Instance(wasm) instanceof WebAssembly.Instance
                ]);
            }
        };
        "#,
    )
    .unwrap();
    fs::write(
        root.join("greet.cjs"),
        "const prefix = require( /* text */ './prefix.cjs'); module.exports = name => prefix + name;",
    ).unwrap();
    fs::write(root.join("prefix.cjs"), "module.exports = 'Hi ';").unwrap();
    fs::write(root.join("config.json"), r#"{"name":"Alex"}"#).unwrap();
    fs::write(root.join("message.txt"), "import './absent.js';\n").unwrap();
    fs::write(root.join("index.html"), "<p>Ñ</p>").unwrap();
    fs::write(root.join("query.sql"), "SELECT 1").unwrap();
    fs::write(root.join("bytes.bin"), [0, 127, 128, 255]).unwrap();
    fs::write(root.join("empty.wasm"), b"\0asm\x01\0\0\0").unwrap();
    let t = start_worker(&dir);
    let response: Value = send(t.request(Method::GET, "/"), 200).json().unwrap();
    assert_eq!(
        response,
        json!([
            "Hi Alex",
            "import './absent.js';\n",
            "<p>Ñ</p>",
            "SELECT 1",
            true,
            [0, 127, 128, 255],
            true
        ])
    );
}

#[test]
fn explicit_modules_still_support_computed_imports() {
    let t = Twin::start(
        &[],
        &[
            (
                "z.mjs",
                r#"
        import {key} from './key.js';
        export default {
            async fetch() { return new Response((await import('./' + key)).default) }
        };"#,
            ),
            ("a.mjs", "export default 'lazy'"),
            ("key.js", "export const key = 'a.mjs';"),
        ],
    );
    assert_eq!(
        send(t.request(Method::GET, "/"), 200).text().unwrap(),
        "lazy"
    );
}

// Use an absent executable so invalid fixtures can never start a server.
fn rejected(dir: &TempDir, args: &[&str], expected: &str) {
    let output = Command::new(env!("CARGO_BIN_EXE_tinyflare"))
        .current_dir(dir.path())
        .args([
            "--port",
            "0",
            "--state",
            "state",
            "--workerd",
            "./absent-workerd",
        ])
        .args(args)
        .output()
        .unwrap();
    let error = String::from_utf8_lossy(&output.stderr);
    assert!(
        !output.status.success() && error.contains(expected),
        "{args:?} expected {expected:?}, got {error}"
    );
}

#[test]
fn rejects_bad_module_inputs_before_starting_workerd() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    let args = ["--worker", "app.mjs"];
    fs::write(root.join("app.mjs"), "").unwrap();
    rejected(&dir, &["--module", "app.mjs"], "--module requires --worker");
    rejected(
        &dir,
        &["--worker", "app.mjs", "--module", "./app.mjs"],
        "Duplicate module",
    );
    fs::write(root.join("bad.json"), "{").unwrap();
    fs::write(root.join("bad.txt"), [255]).unwrap();
    fs::write(root.join("bad.wasm"), "text").unwrap();
    rejected(&dir, &["--worker", "bad.json"], "must be an ES module");
    for (spec, error) in [
        ("missing.mjs", "Module missing.mjs"),
        ("bad name.mjs", "Invalid module name"),
        ("bad.json", "Invalid JSON module"),
        ("bad.txt", "Invalid UTF-8 module"),
        ("bad.wasm", "Invalid Wasm module"),
    ] {
        fs::write(root.join("app.mjs"), format!("import './{spec}';")).unwrap();
        rejected(&dir, &args, error);
    }
}

#[test]
fn confines_explicit_and_discovered_files_to_worker_root() {
    let dir = tempfile::tempdir().unwrap();
    let root = dir.path();
    fs::create_dir(root.join("worker")).unwrap();
    fs::write(root.join("outside.js"), "export default 1;").unwrap();
    let entry = root.join("worker/app.js");
    fs::write(&entry, "import '/outside.js';").unwrap();
    rejected(&dir, &["--worker", "worker/app.js"], "Absolute module path");
    fs::write(&entry, "import '../outside.js';").unwrap();
    let error = "outside Worker directory";
    rejected(&dir, &["--worker", "worker/app.js"], error);
    fs::write(&entry, "").unwrap();
    rejected(
        &dir,
        &["--worker", "worker/app.js", "--module", "outside.js"],
        error,
    );
    #[cfg(unix)]
    {
        std::os::unix::fs::symlink("../outside.js", root.join("worker/link.js")).unwrap();
        fs::write(&entry, "import './link.js';").unwrap();
        rejected(&dir, &["--worker", "worker/app.js"], error);
    }
}
