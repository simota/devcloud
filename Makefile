# devcloud Makefile
#
# Convenience wrapper for the commands documented in AGENTS.md and README.md.
# Run `make help` to see all available targets.

SHELL          := /bin/bash
.DEFAULT_GOAL  := help

# ---- Tunables ----------------------------------------------------------------
CARGO          ?= cargo
NPM            ?= npm
BIN_DIR        ?= bin
BIN            ?= $(BIN_DIR)/devcloud
ORCH_PKG       ?= devcloud-orchestrator
DASHBOARD_DIR  ?= web/dashboard
# Every scripts/<name>-e2e.sh smoke script, so new scripts need no Makefile edit.
E2E_SERVICES   ?= $(sort $(patsubst scripts/%-e2e.sh,%,$(wildcard scripts/*-e2e.sh)))
# Services whose scripts/<svc>-autoloop/verify.sh is the final acceptance gate.
VERIFY_SERVICES ?= mail s3 gcs dynamodb bigquery sqs pubsub redis redshift applicationautoscaling lambda cloudrun
VERIFY_STAGE   ?= full

.PHONY: help

help: ## Show this help.
	@awk 'BEGIN {FS = ":.*?## "; printf "Usage: make \033[36m<target>\033[0m\n\nTargets:\n"} \
	     /^[a-zA-Z0-9_.-]+:.*?## / {printf "  \033[36m%-26s\033[0m %s\n", $$1, $$2}' $(MAKEFILE_LIST)
	@printf "\nPer-service targets:\n"
	@printf "  \033[36m%-26s\033[0m %s\n" "e2e-<svc>"    "Run scripts/<svc>-e2e.sh (<svc>: $(E2E_SERVICES))"
	@printf "  \033[36m%-26s\033[0m %s\n" "verify-<svc>" "Run scripts/<svc>-autoloop/verify.sh at VERIFY_STAGE=$(VERIFY_STAGE) (<svc>: $(VERIFY_SERVICES))"

# ---- Rust: build & run -------------------------------------------------------
.PHONY: build run init up dashboard reset fmt check test

build: ## Build the devcloud CLI and copy it to bin/devcloud.
	@mkdir -p $(BIN_DIR)
	$(CARGO) build -p $(ORCH_PKG)
	cp target/debug/devcloud $(BIN)

run: build ## Build then run `devcloud up` from the built binary.
	./$(BIN) up

init: ## Initialize configured storage and create the default config on a new workspace.
	$(CARGO) run -p $(ORCH_PKG) -- init

up: ## Start all enabled services + dashboard (Ctrl-C to stop).
	$(CARGO) run -p $(ORCH_PKG) -- up

dashboard: ## Print the configured dashboard URL (does not start anything).
	$(CARGO) run -p $(ORCH_PKG) -- dashboard

reset: ## Clear and recreate the configured storage directories (stop devcloud first).
	$(CARGO) run -p $(ORCH_PKG) -- reset

fmt: ## Format the Rust workspace.
	$(CARGO) fmt --all

check: ## Check the Rust workspace.
	$(CARGO) check --workspace

test: ## Run Rust workspace tests.
	$(CARGO) test --workspace

.PHONY: check-repo
check-repo: ## Check repository rules (gate stages, tracked state, raw HTML, cited paths).
	scripts/check-repo.sh

# ---- Dashboard (React / Vite) ------------------------------------------------
.PHONY: dashboard-install dashboard-dev dashboard-build dashboard-typecheck

dashboard-install: ## npm install in web/dashboard.
	cd $(DASHBOARD_DIR) && $(NPM) install

dashboard-dev: ## Vite dev server (proxies /api to a running devcloud up).
	cd $(DASHBOARD_DIR) && $(NPM) run dev

dashboard-build: ## Typecheck + emit static assets into services/dashboard/assets/react.
	cd $(DASHBOARD_DIR) && $(NPM) run build

dashboard-typecheck: ## TypeScript check only.
	cd $(DASHBOARD_DIR) && $(NPM) run typecheck

# ---- E2E smoke ---------------------------------------------------------------
# `make e2e-s3` etc. — boot devcloud up, exercise the service, tear down.
.PHONY: $(addprefix e2e-,$(E2E_SERVICES)) e2e-all

$(addprefix e2e-,$(E2E_SERVICES)): e2e-%:
	bash scripts/$*-e2e.sh

e2e-all: ## Run every per-service E2E smoke script sequentially.
	@for svc in $(E2E_SERVICES); do \
		echo "==> e2e: $$svc"; \
		bash scripts/$$svc-e2e.sh || exit $$?; \
	done

# ---- Acceptance gates (per-service autoloops) --------------------------------
# `make verify-s3` runs scripts/s3-autoloop/verify.sh at VERIFY_STAGE=$(VERIFY_STAGE).
.PHONY: $(addprefix verify-,$(VERIFY_SERVICES)) verify-all

$(addprefix verify-,$(VERIFY_SERVICES)): verify-%:
	VERIFY_STAGE=$(VERIFY_STAGE) bash scripts/$*-autoloop/verify.sh

verify-all: ## Run every per-service acceptance gate sequentially.
	@for svc in $(VERIFY_SERVICES); do \
		echo "==> verify($(VERIFY_STAGE)): $$svc"; \
		VERIFY_STAGE=$(VERIFY_STAGE) bash scripts/$$svc-autoloop/verify.sh || exit $$?; \
	done

# ---- Housekeeping ------------------------------------------------------------
.PHONY: clean clean-dashboard

clean: ## Remove the copied CLI binary (bin/). Use `make reset` to clear runtime data.
	rm -rf $(BIN_DIR)

# The built bundle under services/dashboard/assets/react is committed and embedded
# at compile time, so it is not removed here; `make dashboard-build` regenerates it.
clean-dashboard: ## Remove web/dashboard/node_modules.
	rm -rf $(DASHBOARD_DIR)/node_modules
