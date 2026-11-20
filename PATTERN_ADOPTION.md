# PATTERN_ADOPTION

Relationship to the pattern canon. Format: references/adoption-format.md in the pattern-standards canon.

| Pattern | Status | Evidence |
|---|---|---|
| T13 | adopted | pkg/config/config.go (typed core modules; main.go wires the poll loop and signal handling) |
| T1 | adopted | main.go:21 (config parsed once into typed structs, defaults applied, no revalidation) |
