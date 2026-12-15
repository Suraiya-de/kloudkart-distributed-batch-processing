# Container lifecycle targets: start, stop, list, history UI and a shell inside the Spark container.

# up: start Jupyter and Spark in the background, then list the containers
up:
	$(COMPOSE) up -d
	$(COMPOSE) ps

# down: stop and remove the containers
down:
	$(COMPOSE) down

# ps: list the containers
ps:
	$(COMPOSE) ps

# history-ui: start the Spark history server profile and print its address
history-ui:
	$(COMPOSE) --profile history up -d spark-history
	@echo "Spark history server: http://localhost:18080"

# shell: open an interactive bash shell inside the Spark container
shell:
	$(COMPOSE) exec spark bash
