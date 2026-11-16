# Checks of the model with the LikeC4 CLI (needs node).
LIKEC4_VERSION ?= 1.59.4
LIKEC4 = npx --yes likec4@$(LIKEC4_VERSION)

.PHONY: validate format format-check serve

validate: ## parse the model and resolve its references
	$(LIKEC4) validate .

format: ## rewrite the .c4 sources in canonical form
	$(LIKEC4) format .

format-check:
	$(LIKEC4) format --check .

serve: ## the interactive diagrams with live reload
	$(LIKEC4) start .
