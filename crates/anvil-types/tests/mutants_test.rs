#![forbid(unsafe_code)]
#![allow(clippy::unwrap_used, clippy::expect_used, clippy::panic)]

use anvil_types::mutants::{ALL, MutantId, active, is, set_active};

#[test]
fn test_mutant_id_roundtrip_and_metadata() {
    assert_eq!(ALL.len(), 20);
    for (idx, &mutant) in ALL.iter().enumerate() {
        let code = u8::try_from(idx + 1).expect("20 mutants fit in u8");
        assert_eq!(MutantId::from_code(code), Some(mutant));
        let name = mutant.name();
        assert_eq!(MutantId::parse(name), Some(mutant));
        assert_eq!(MutantId::parse(&code.to_string()), Some(mutant));
        assert_ne!(mutant.description(), "");
    }
    assert_eq!(MutantId::from_code(0), None);
    assert_eq!(MutantId::from_code(21), None);
    assert_eq!(MutantId::parse("none"), None);
    assert_eq!(MutantId::parse("NONE"), None);
    assert_eq!(MutantId::parse("off"), None);
    assert_eq!(MutantId::parse(""), None);
    assert_eq!(MutantId::parse("M99"), None);
    assert_eq!(MutantId::parse("invalid"), None);
}

#[test]
fn test_mutant_selector_without_feature_is_inactive() {
    set_active(Some(MutantId::M01));
    #[cfg(not(feature = "mutants"))]
    {
        assert_eq!(active(), None);
        assert!(!is(MutantId::M01));
    }
    #[cfg(feature = "mutants")]
    {
        assert_eq!(active(), Some(MutantId::M01));
        assert!(is(MutantId::M01));
        assert!(!is(MutantId::M02));
    }
    set_active(None);
    assert_eq!(active(), None);
}
