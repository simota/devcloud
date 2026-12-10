# web/dashboard

- `npm ci`, then `npm test` (unit tests), `npm run typecheck`, and `npm run build`. The build writes `services/dashboard/assets/react`, which the Rust dashboard crate embeds. Commit the rebuilt bundle with your UI changes, because CI fails if it differs from the source.
- `npm run dev` proxies `/api` to a running `devcloud up` on port 18025. Run `npm run test:browser` against the built CLI (`cargo build -p devcloud-orchestrator`).
- Never render raw HTML (`dangerouslySetInnerHTML`, `innerHTML`). check-repo rejects it.
