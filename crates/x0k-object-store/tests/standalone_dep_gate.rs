//! Gate proving `x0k-object-store` built with `--no-default-features --features s3,cli`
//! depends on zero private `x0k-*` crates.

use std::process::Command;

fn cargo_tree(extra: &[&str]) -> Option<String> {
    let mut args = vec!["tree", "-p", "x0k-object-store", "--edges", "normal"];
    args.extend_from_slice(extra);
    let out = Command::new(env!("CARGO"))
        .args(&args)
        .env_remove("CARGO_RESOLVER_FEATURE_UNIFICATION")
        .env_remove("CARGO_UNSTABLE_FEATURE_UNIFICATION")
        .output()
        .ok()?;
    if !out.status.success() {
        panic!(
            "`cargo tree {}` failed (exit {:?}):\n{}",
            args.join(" "),
            out.status.code(),
            String::from_utf8_lossy(&out.stderr),
        );
    }
    Some(String::from_utf8_lossy(&out.stdout).into_owned())
}

fn assert_single_root(tree: &str) {
    let roots: Vec<&str> = tree
        .lines()
        .filter(|line| line.starts_with(|c: char| c.is_ascii_alphanumeric()))
        .collect();
    assert!(
        roots.len() == 1 && roots[0].starts_with("x0k-object-store v"),
        "expected single root `x0k-object-store`, got {:?}",
        roots.iter().take(5).collect::<Vec<_>>(),
    );
}

fn x0k_crates_in_closure(tree: &str) -> Vec<String> {
    let mut found = std::collections::BTreeSet::new();
    for line in tree.lines() {
        let trimmed = line.trim_start_matches(|c: char| {
            c.is_whitespace() || matches!(c, '│' | '├' | '└' | '─')
        });
        if let Some(name) = trimmed.split_whitespace().next() {
            if name.starts_with("x0k-") && name != "x0k-object-store" {
                found.insert(name.to_string());
            }
        }
    }
    found.into_iter().collect()
}

#[test]
fn standalone_features_have_zero_private_x0k_dependencies() {
    let tree = cargo_tree(&["--no-default-features", "--features", "s3,cli"])
        .expect("cargo tree available");
    assert_single_root(&tree);
    let forbidden = x0k_crates_in_closure(&tree);
    assert!(
        forbidden.is_empty(),
        "standalone x0k-object-store (--no-default-features --features s3,cli) must have zero private x0k-* deps, found: {forbidden:?}",
    );
}
