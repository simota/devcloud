# web/dashboard

- `npm ci`, then `npm test` (unit tests), `npm run typecheck`, and `npm run build`. The build writes `services/dashboard/assets/react`, which the Rust dashboard crate embeds.
- `npm run dev` proxies `/api` to a running `devcloud up` on port 18025. Run `npm run test:browser` against the built CLI (`cargo build -p devcloud-orchestrator`).
