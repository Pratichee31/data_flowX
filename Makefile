# DataFlowX Makefile - Easy Commands for Students
# Just type "make <command>" in your terminal!

.PHONY: help up down logs clean restart

# Show help by default
help:
	@echo "🎓 DataFlowX - Student ETL Pipeline Project"
	@echo ""
	@echo "Quick Start Commands:"
	@echo "  make up        - Start everything (first time takes 2-3 minutes)"
	@echo "  make down      - Stop everything"
	@echo "  make logs      - See what's happening"
	@echo "  make restart   - Restart all services"
	@echo "  make clean     - Remove all data (fresh start)"
	@echo ""
	@echo "After 'make up', go to: http://localhost:8080"
	@echo "  Username: admin"
	@echo "  Password: admin"
	@echo ""

# Start all services
up:
	@echo "🚀 Starting DataFlowX..."
	@mkdir -p airflow/logs
	@echo "AIRFLOW_UID=$$(id -u)" > .env
	docker compose up -d
	@echo ""
	@echo "✅ Services are starting up!"
	@echo ""
	@echo "Wait 1-2 minutes, then visit:"
	@echo "  🌐 Airflow UI: http://localhost:8080"
	@echo "     Username: admin"
	@echo "     Password: admin"
	@echo ""
	@echo "💡 Tip: Run 'make logs' to see what's happening"
	@echo ""

# Stop all services
down:
	@echo "⏹️  Stopping DataFlowX..."
	docker compose down
	@echo "✅ Everything stopped!"

# Show logs
logs:
	@echo "📋 Showing logs (Ctrl+C to exit)..."
	docker compose logs -f

# Restart everything
restart: down up
	@echo "🔄 Restarted!"

# Clean up everything (removes all data!)
clean:
	@echo "🧹 Cleaning up everything..."
	@echo "⚠️  This will delete ALL data!"
	@read -p "Are you sure? (y/N) " confirm && [ "$$confirm" = "y" ]
	docker compose down -v
	rm -rf airflow/logs/*
	@echo "✅ All clean! Run 'make up' to start fresh."

# Check if services are running
status:
	@echo "📊 Service Status:"
	@docker compose ps
