.PHONY: all build test bench clean run docker-build docker-verify docker-ci docker-run help release-patch release-minor release-major publish-crate check

# Note: Integration tests that spawn servers are excluded from CI coverage runs
# due to timing/resource issues in the coverage environment. Use 'make coverage-full'
# during release preparation to run ALL tests including integration tests.

# Default target
all: build

# Build the project in release mode
build:
	cargo build --release

# Build for a specific target
build-target:
	@if [ -z "$(TARGET)" ]; then echo "Usage: make build-target TARGET=x86_64-unknown-linux-gnu"; exit 1; fi
	@echo "Building for target: $(TARGET)"
	cargo build --release --target $(TARGET)

# Build all release targets
build-all-targets:
	@echo "Building for all targets..."
	@$(MAKE) build-target TARGET=x86_64-unknown-linux-gnu
	@$(MAKE) build-target TARGET=x86_64-unknown-linux-musl
	@$(MAKE) build-target TARGET=x86_64-pc-windows-msvc || echo "Skipping Windows build on non-Windows host"
	@$(MAKE) build-target TARGET=x86_64-apple-darwin || echo "Skipping macOS x64 build on non-macOS host"
	@$(MAKE) build-target TARGET=aarch64-apple-darwin || echo "Skipping macOS ARM build on non-macOS host"

# Run all tests
test:
	cargo test --all-features --verbose

# Run unit tests only
test-unit:
	cargo test --lib --all-features --verbose

# Run integration tests only
test-integration:
	cargo test --test '*' --all-features --verbose

# Run tests with no default features (excluding integration tests)
test-no-features:
	cargo test --lib --bins --no-default-features --verbose

# Drop yamlbase's own build outputs and keep the dependencies. CI runs this
# after restoring a cached target/: cargo decides freshness by mtime, and a
# cache saved by a concurrent run after this checkout looks newer than the
# sources, so its yamlbase binary would be tested as if current.
.PHONY: clean-package
clean-package:
	cargo clean -p yamlbase

.PHONY: install-psql-windows
install-psql-windows:
	pwsh -NoProfile -File scripts/install-psql-windows.ps1

.PHONY: test-psql-windows
test-psql-windows:
	pwsh -NoProfile -File scripts/test-psql-windows.ps1

# Check that the runner provides the PostgreSQL and MySQL clients the client tests use.
.PHONY: verify-db-clients
verify-db-clients:
	psql --version
	mysql --version

# Builds psql from the pinned PostgreSQL source release into PSQL_PREFIX.
PSQL_PREFIX ?= $(HOME)/.cache/yamlbase-psql
.PHONY: install-psql-macos
install-psql-macos:
	scripts/install-psql-macos.sh "$(PSQL_PREFIX)"

# Installs the pinned cargo-zigbuild and Zig into a virtualenv at ZIGBUILD_VENV
# (Linux aarch64 only; the wheel hashes are for that platform).
ZIGBUILD_VENV ?= $(HOME)/.cache/yamlbase-zigbuild
.PHONY: install-zigbuild
install-zigbuild:
	python3 -m venv "$(ZIGBUILD_VENV)"
	"$(ZIGBUILD_VENV)/bin/pip" install --quiet --require-hashes --only-binary=:all: -r scripts/zigbuild-requirements.txt
	"$(ZIGBUILD_VENV)/bin/cargo-zigbuild" --version

# Run tests with coverage (excluding integration tests that spawn servers)
coverage:
	cargo llvm-cov --all-features --workspace --lcov --output-path lcov.info \
		--ignore-filename-regex '(mysql_caching_sha2_test|mysql_protocol_test|mysql_auth_test|mysql_8_integration_test)\.rs'

# Run ALL tests with coverage (including integration tests) - for release prep
coverage-full:
	cargo llvm-cov --all-features --workspace --lcov --output-path lcov-full.info

# Run tests with coverage and generate HTML report
coverage-html:
	cargo llvm-cov --all-features --workspace --html

# Open coverage report
coverage-open: coverage-html
	open target/llvm-cov/html/index.html || xdg-open target/llvm-cov/html/index.html

# Run benchmarks
bench:
	cargo bench --bench sql_performance --all-features

# Clean build artifacts
clean:
	cargo clean
	rm -rf target/
	rm -rf docker-context/


fmt:
	cargo fmt
	cargo clippy --fix --allow-dirty --allow-staged
	cargo fix --allow-dirty --allow-staged

lint:
	cargo clippy --all-targets --all-features -- -D warnings

check:
	cargo check --all-targets --all-features

# Run the server locally
run:
	cargo run -- -f examples/sample_database.yaml --verbose

# Build Docker image (local, current platform only)
docker-build:
	docker build -t yamlbase:latest .

# Build Docker image using cargo install from crates.io
docker-build-install:
	docker build -f Dockerfile.install -t yamlbase:crates-latest .

# Setup Docker buildx for multi-platform builds
docker-setup:
	@if ! docker buildx ls | grep -q yamlbase-builder; then \
		docker buildx create --name yamlbase-builder --driver docker-container --bootstrap || true; \
	fi
	docker buildx use yamlbase-builder
	docker buildx inspect --bootstrap

# Build multi-platform Docker image using buildx
docker-buildx: docker-setup
	docker buildx build --platform linux/amd64 -t yamlbase:latest .


# Login to GitHub Container Registry
docker-login:
	@if [ -z "$$GITHUB_TOKEN" ]; then echo "Error: GITHUB_TOKEN not set"; exit 1; fi
	@echo "$$GITHUB_TOKEN" | docker login ghcr.io -u $$GITHUB_ACTOR --password-stdin

# Push multi-platform image to GitHub Container Registry
docker-push: docker-login docker-buildx
	@if [ -z "$(VERSION)" ]; then echo "Usage: make docker-push VERSION=0.1.0"; exit 1; fi
	docker buildx build --platform linux/amd64 \
		-t ghcr.io/rvben/yamlbase:$(VERSION) \
		-t ghcr.io/rvben/yamlbase:latest \
		--push .

# Push multi-platform image to Docker Hub
docker-push-dockerhub: docker-login docker-buildx
	# @if [ -z "$(VERSION)" ]; then echo "Usage: make docker-push VERSION=0.1.0"; exit 1; fi
	docker buildx build --platform linux/amd64,linux/arm64 \
		-t docker.io/rvben/yamlbase:$(VERSION) \
		-t docker.io/rvben/yamlbase:latest \
		--push .


# Check that the Docker daemon and buildx are available.
docker-verify:
	docker info --format '{{.ServerVersion}}'
	docker buildx version

# Build the linux/amd64 image with the default builder and smoke-test it offline.
docker-ci:
	docker buildx build --builder default --platform linux/amd64 --load \
		--build-arg CARGO_BUILD_JOBS=1 -t yamlbase:ci .
	docker run --rm --network none yamlbase:ci --version

# Run with Docker
docker-run:
	docker run -d --name yamlbase -p 5432:5432 -v $$(pwd)/examples/sample_database.yaml:/data/database.yaml yamlbase:latest

# Stop Docker containers
docker-stop:
	docker stop yamlbase && docker rm yamlbase || true

# Check formatting
fmt-check:
	cargo fmt -- --check

# Run all CI checks (format, lint, type check, test)
ci: fmt-check check lint build test

# Run security audit
audit:
	cargo audit

# Fuzz the SQL executor and the YAML loader for FUZZ_TIME seconds each
# (requires a nightly toolchain and cargo-fuzz; see fuzz/README.md). New
# inputs go to fuzz/corpus/ (ignored); the checked-in seeds are read-only.
FUZZ_TIME ?= 60
FUZZ_CARGO ?= cargo +nightly
FUZZ_HOST := $(shell rustc -vV | sed -n 's/^host: //p')

# fuzz/ is also a directory, so the target must be phony to run at all.
.PHONY: fuzz
fuzz:
	mkdir -p fuzz/corpus/sql fuzz/corpus/yaml
	$(FUZZ_CARGO) fuzz run --target $(FUZZ_HOST) sql fuzz/corpus/sql fuzz/seeds/sql -- -max_total_time=$(FUZZ_TIME)
	$(FUZZ_CARGO) fuzz run --target $(FUZZ_HOST) yaml fuzz/corpus/yaml examples -- -max_total_time=$(FUZZ_TIME)

# Test with PostgreSQL client
test-postgres:
	@echo "Testing PostgreSQL connectivity..."
	@./test_queries.sh || true

# Test with MySQL client
test-mysql:
	@echo "Testing MySQL connectivity..."
	@./test_mysql_queries.sh || true

# Integration tests with real clients
integration-test:
	@echo "Running integration tests..."
	@cargo build --release
	@echo "Starting PostgreSQL server on port 5432..."
	@./target/release/yamlbase -f examples/sample_database.yaml --protocol postgres -p 5432 &
	@PG_PID=$$!; \
	sleep 2; \
	echo "Starting MySQL server on port 3306..."; \
	./target/release/yamlbase -f examples/sample_database.yaml --protocol mysql -p 3306 & \
	MYSQL_PID=$$!; \
	sleep 2; \
	echo "Running Python integration tests..."; \
	if uv run examples/python_integration.py; then \
		echo "✅ Integration tests passed"; \
	else \
		echo "❌ Integration tests failed"; \
	fi; \
	kill $$PG_PID $$MYSQL_PID 2>/dev/null || true; \
	pkill yamlbase || true

# Release with vership: it runs the checks, bumps Cargo.toml and Cargo.lock,
# writes the changelog, commits, tags vX.Y.Z and pushes the branch and tag.
release-patch:
	vership bump patch

release-minor:
	vership bump minor

release-major:
	vership bump major

# Publish to crates.io
publish-crate:
	@if [ -z "$$CARGO_REGISTRY_TOKEN" ]; then echo "Error: CARGO_REGISTRY_TOKEN not set"; exit 1; fi
	cargo publish

# Deploy secrets to GitHub
gh-secrets:
	@if [ ! -f .env ]; then \
		echo "Error: .env file not found. Copy .env.example to .env and fill in your values."; \
		exit 1; \
	fi
	@echo "Loading environment variables from .env..."
	@export $$(grep -v '^#' .env | xargs) && \
		gh secret set DOCKER_USERNAME --body "$$DOCKER_USERNAME" && \
		echo "✓ Set DOCKER_USERNAME" && \
		gh secret set DOCKER_PASSWORD --body "$$DOCKER_PASSWORD" && \
		echo "✓ Set DOCKER_PASSWORD"
	@echo "GitHub secrets deployed successfully!"

# Dry run publish to crates.io
publish-crate-dry:
	cargo publish --dry-run

# Release preparation
release-prep:
	@if [ -f scripts/prepare-release.sh ]; then \
		./scripts/prepare-release.sh; \
	else \
		echo "Release preparation script not found"; \
	fi

# Check if ready for release
release-check:
	@echo "Checking release readiness..."
	@echo ""
	@echo "1. Running tests..."
	@cargo test --quiet
	@echo "✓ Tests passed"
	@echo ""
	@echo "2. Checking formatting..."
	@cargo fmt -- --check
	@echo "✓ Code is formatted"
	@echo ""
	@echo "3. Running clippy..."
	@cargo clippy --all-targets --all-features -- -D warnings
	@echo "✓ No clippy warnings"
	@echo ""
	@echo "4. Security audit..."
	@cargo audit || echo "⚠ Security audit failed (non-blocking)"
	@echo ""
	@echo "5. Checking documentation..."
	@cargo doc --no-deps --quiet
	@echo "✓ Documentation builds"
	@echo ""
	@echo "6. Dry-run crates.io publish..."
	@cargo publish --dry-run --allow-dirty
	@echo "✓ Package is ready for crates.io"
	@echo ""
	@echo "✅ All checks passed! Ready for release."
	@echo ""
	@echo "Next steps:"
	@echo "  make release-patch (or release-minor / release-major)"

# Help target
help:
	@echo "Available targets:"
	@echo ""
	@echo "Building:"
	@echo "  make build                 - Build the project in release mode"
	@echo "  make build-target TARGET=  - Build for a specific target"
	@echo "  make build-all-targets     - Build for all supported targets"
	@echo ""
	@echo "Testing:"
	@echo "  make test                  - Run all tests"
	@echo "  make test-unit            - Run unit tests only"
	@echo "  make test-integration     - Run integration tests only"
	@echo "  make test-no-features     - Run tests without default features"
	@echo "  make coverage             - Run tests with coverage report"
	@echo "  make coverage-html        - Generate HTML coverage report"
	@echo "  make coverage-open        - Open HTML coverage report"
	@echo "  make bench                - Run benchmarks"
	@echo "  make test-postgres        - Test with PostgreSQL client"
	@echo "  make test-mysql           - Test with MySQL client"
	@echo "  make integration-test     - Run integration tests with clients"
	@echo ""
	@echo "Code Quality:"
	@echo "  make lint                 - Run linting with clippy"
	@echo "  make fmt                  - Format code"
	@echo "  make fmt-check            - Check code formatting"
	@echo "  make check                - Type check the code"
	@echo "  make ci                   - Run all CI checks"
	@echo "  make audit                - Run security audit"
	@echo "  make fuzz                 - Fuzz the SQL executor and YAML loader (requires nightly)"
	@echo ""
	@echo "Docker:"
	@echo "  make docker-build         - Build Docker image (current platform)"
	@echo "  make docker-buildx        - Build multi-platform image"
	@echo "  make docker-push VERSION= - Push multi-platform image"
	@echo "  make docker-run           - Run with Docker"
	@echo "  make docker-stop          - Stop Docker containers"
	@echo ""
	@echo "Release:"
	@echo "  make release-check        - Check if ready for release"
	@echo "  make release-prep         - Prepare a new release"
	@echo "  make release-patch        - Release a patch version with vership"
	@echo "  make release-minor        - Release a minor version with vership"
	@echo "  make release-major        - Release a major version with vership"
	@echo "  make publish-crate        - Publish to crates.io"
	@echo "  make publish-crate-dry    - Dry run crates.io publish"
	@echo ""
	@echo "Other:"
	@echo "  make run                  - Run the server locally"
	@echo "  make clean                - Clean build artifacts"
	@echo "  make help                 - Show this help message"
