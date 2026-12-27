# Contribute

Describe the behavior a caller will observe, find the owning component and choose a test for the change.

## Turn a failure into a test

For example, suppose a request loses its response after the account commits. The client repeats the ID and amount. The expected outcome is one balance change and the same stored response. Change the amount under the same ID and expect a conflict. The [account fixture](../../../../examples/multi-tenant/README.md) demonstrates both paths.

Put checks beside the component that decides the outcome. A pure decision test can show which effects are requested. A storage test can show rollback. A process restart verifies that a later invocation can actually recover a retained receipt.

## Verify a documentation change

Run from the repository root. Rebuild the offline catalog when its source guides change. The website also reads checked-in example code, so a changed function can require reviewing its excerpt.

```sh
python3 tools/docs/check.py
cd packages/docs
npm ci
npm run build
npm test
npm run check:export
```

Review [documentation maintenance](../../../../docs/25-documentation-maintenance.md) for generation steps. Include the commands you ran, the environment and which failures you exercised in the review. Keep local tutorial results separate from qualification of a production deployment.
