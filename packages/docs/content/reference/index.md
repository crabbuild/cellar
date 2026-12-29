# Reference

Look up an SDK method, a node setting or a command and jump to the code that defines it.

## Resolve a project setting

For the counter, the project selects a binary, an application version and a namespace. The registration code determines which implementation that version can run. Inspect both sides from the repository root.

```sh
grep -nE '"(binary|application_version|class_name)"' examples/native-counter/project.json
grep -nE 'register\(|namespace\(' examples/native-counter/main.rs
```

Look for the active version in the registrations and the namespace used for dispatch. A missing class, a call to a different binding and a process running an older artifact need different fixes.

| Question | Primary reference |
| --- | --- |
| What can a handler call and how long is its handle valid? | [SDK map](../../../../docs/22-api-reference.md) and [lifetimes](../../../../docs/05-sdk-and-lifetimes.md) |
| Which command builds a package or starts a local project? | [CLI](../../../../docs/23-cli-reference.md) |
| Who supplies a limit or timeout? | [Configuration](../../../../docs/11-configuration.md) |
| What do epoch, activation and proof mean? | [Glossary](../../../../docs/24-glossary.md) |
| Has a proposed behavior been qualified? | [Designs and decisions](../../../../docs/design/README.md) |

When comparing a report with a current implementation, record the revision of each. The source links in code examples include the exact file and range used for that build.
