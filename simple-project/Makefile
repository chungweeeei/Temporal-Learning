.PHONY: terminate

WID ?= workflow-id

terminate:
	@echo "Terminating the workflow with ID '$(WID)'..."
	@docker exec -it temporal-admin-tools temporal workflow terminate --workflow-id "$(WID)" --reason "test"