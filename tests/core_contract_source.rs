use membus_scratchpads::{contract_digest, CONTRACT, CONTRACT_SHA256};

#[test]
fn contract_attribution_and_published_digest_match_the_built_interfaces() {
    let contract: serde_json::Value = serde_json::from_slice(CONTRACT).unwrap();
    let source = contract["source_contract"].as_str().unwrap();
    for built in [
        "src/lib.rs",
        "Core::new",
        "Core::execute",
        "src/main.rs",
        "scratch contract",
    ] {
        assert!(
            source.contains(built),
            "missing built contract attribution: {built}"
        );
    }
    assert!(!source.contains("PLAN"));
    assert_eq!(contract_digest(), CONTRACT_SHA256);
    assert!(include_str!("../README.md").contains(CONTRACT_SHA256));
}
