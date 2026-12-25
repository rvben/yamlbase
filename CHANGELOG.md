# Changelog

All notable changes to this project will be documented in this file.

The format is based on [Keep a Changelog](https://keepachangelog.com/en/1.0.0/),
and this project adheres to [Semantic Versioning](https://semver.org/spec/v2.0.0.html).

## [Unreleased]

## [0.8.3](https://github.com/rvben/yamlbase/compare/v0.8.2...v0.8.3) - 2026-12-25

### Fixed

- **mysql**: keep passwords out of the debug log ([5174df0](https://github.com/rvben/yamlbase/commit/5174df06b71b79c1fae152c9bc2a252ae15a4e1a))
- **postgres**: let clients without a password connect with --allow-anonymous ([2254297](https://github.com/rvben/yamlbase/commit/225429778551f971a1dbf981d600eeaff1e13717))
- **postgres**: keep passwords out of the debug log ([2254297](https://github.com/rvben/yamlbase/commit/225429778551f971a1dbf981d600eeaff1e13717))

## [0.8.2](https://github.com/rvben/yamlbase/compare/v0.8.1...v0.8.2) - 2026-12-25

### Changed

- **yaml**: a row that leaves out a nullable column with a `DEFAULT` gets that default instead of NULL
- **sql**: a comparison with NULL, such as `name = NULL` or `name != 'x'` where the name is NULL, selects no rows, and quoted literals are compared as the type of the column
- **postgres**: a catalog query that cannot be answered returns an error instead of unrelated rows
- **postgres**: an unqualified catalog name such as `pg_class` refers to the catalog, also when a table in the database file has that name
- **postgres**: booleans in text format are sent as `t` and `f`
- **postgres**: parameters of prepared statements have the type of the column they are used with, so a client that checks types may need a cast, for example to pass a floating-point value for a `DECIMAL` column
- **library**: a handle from `Storage::database()` keeps the database it was taken from and does not follow a later reload

### Fixed

- **mysql**: show keys, defaults and exact types of a table ([611cc9f](https://github.com/rvben/yamlbase/commit/611cc9ff7d7d814d4c1de8afacd522c8b6122a18))
- **postgres**: answer catalog queries from the served schema ([0cb3f03](https://github.com/rvben/yamlbase/commit/0cb3f037f0ebe4c6d14b105bc31dccd82edae34b))
- **yaml**: apply column defaults to rows that leave a column out ([ad98e53](https://github.com/rvben/yamlbase/commit/ad98e531a05e326270f40630eb3c2646e6e67d5c))
- **sql**: compare values by type and treat NULL as unknown ([1c210b4](https://github.com/rvben/yamlbase/commit/1c210b4e049e079d52ddcb9611ed46c75d1028fa))
- **hot-reload**: stop HotReloadManager from ignoring quick changes ([57eb769](https://github.com/rvben/yamlbase/commit/57eb769372e0d4f9b7eb404fe2fdfa704c8a183a))
- **server**: replace the database without waiting for running queries ([4f361e9](https://github.com/rvben/yamlbase/commit/4f361e97ec84b94a0ebde36df223ca4d9a1af7d6))
- **yaml**: read a quoted DEFAULT up to its closing quote ([866d080](https://github.com/rvben/yamlbase/commit/866d080b7eba59e2ab21ffb0543ce9c8690d6ce1))
- **server**: make --hot-reload reload the database file ([ef1c392](https://github.com/rvben/yamlbase/commit/ef1c392cab5228a9c132d5acbda907596aef382f))
- **yaml**: reject malformed REFERENCES clauses instead of panicking ([13a2cad](https://github.com/rvben/yamlbase/commit/13a2cad6066ad5e4bd5a6eab59be120bbc2e4187))

### Performance

- **ci**: reuse the Windows PostgreSQL client and drop the unused MySQL install ([3b0a572](https://github.com/rvben/yamlbase/commit/3b0a572bb0111bce895f17a4c54709d2bcceed00))

## [0.8.1](https://github.com/rvben/yamlbase/compare/v0.8.0...v0.8.1) - 2026-12-09

### Fixed

- **release**: publish the linux-arm64 binary and the Docker images, which v0.8.0 did not include

## [0.8.0](https://github.com/rvben/yamlbase/compare/v0.7.2...v0.8.0) - 2026-12-08

### Breaking Changes

- **yaml**: read database files with serde-saphyr ([062cb5c](https://github.com/rvben/yamlbase/commit/062cb5c8ea105bdbbc300cd16a33d733ba05a870))

### Added

- **yaml**: load a database from YAML text with parse_yaml_database_str ([3f294c4](https://github.com/rvben/yamlbase/commit/3f294c49626c947a11d5f7008a783e82e6aaf786))
- **mysql**: execute prepared statements with bound parameters ([5d33484](https://github.com/rvben/yamlbase/commit/5d33484b3cc233fbf3fb876b1be6d07f4a0e943a))
- **mysql**: add EXPLAIN, FOUND_ROWS(), ROW_COUNT() and SET TRANSACTION ([359469c](https://github.com/rvben/yamlbase/commit/359469c00c7975a5a3ecb16960cc976c8c184b68))
- **mysql**: add INFORMATION_SCHEMA.TABLE_CONSTRAINTS and STATISTICS ([d77e931](https://github.com/rvben/yamlbase/commit/d77e9316d28048f8cf54fee3912a0a7a71f02b34))
- **mysql**: add SHOW PROCESSLIST, SHOW WARNINGS, SHOW ERRORS and SHOW GRANTS ([435454b](https://github.com/rvben/yamlbase/commit/435454b537a066886129ed9c7aa881ca67805c72))
- **mysql**: support USE and COM_INIT_DB with a per-connection database ([1dfe099](https://github.com/rvben/yamlbase/commit/1dfe099bbdbedfa7d37097f97683b0bba406303b))
- **mysql**: add MySQL scalar and JSON functions ([b7d621e](https://github.com/rvben/yamlbase/commit/b7d621ea69ed8c750d0c209ccb8393f9d6042c05))
- **mysql**: parse MySQL connections with the MySQL dialect ([79fdfd2](https://github.com/rvben/yamlbase/commit/79fdfd23b028ca86a0fc89fc0293bf9671d69a1f))

### Fixed

- **deps**: update serde_json to 1.0.157 for RUSTSEC-2026-0649, -0650 and -0659 ([27ae3c1](https://github.com/rvben/yamlbase/commit/27ae3c1f09fb6573db07c0fda4df7b97ea8c35f5))
- **yaml**: parse column type parameters from the whole definition ([d9ba73f](https://github.com/rvben/yamlbase/commit/d9ba73f51c9658304ed77694c26b4b25cb9a8a6f))
- **postgres**: describe catalog queries with the columns they return ([12caaf4](https://github.com/rvben/yamlbase/commit/12caaf457e8d44bac54edd8a5defba31c35c2e8a))
- **sql**: apply OFFSET when paging query results ([b4ccab0](https://github.com/rvben/yamlbase/commit/b4ccab08cec50ef3caba8e34e175f8c1adf7beff))
- **mysql**: answer INFORMATION_SCHEMA queries through the SQL executor ([1f3f570](https://github.com/rvben/yamlbase/commit/1f3f570a7e0427602ef43e0a532057ab4638ad94))
- **mysql**: honor --allow-anonymous ([9ebcb95](https://github.com/rvben/yamlbase/commit/9ebcb95e1c780763e439a4ed5d219d84901d491d))
- **mysql**: answer multi-statement queries as chained result sets ([3359336](https://github.com/rvben/yamlbase/commit/3359336cd982b05fb350ba471268878e60fe9cb3))
- **mysql**: report MySQL error codes and SQLSTATEs ([d4c89e4](https://github.com/rvben/yamlbase/commit/d4c89e47d7cecf2d1e49a9da9d7f35e77fca89da))
- **test**: bind integration servers to OS-assigned ports ([26a2937](https://github.com/rvben/yamlbase/commit/26a293701d36dd630eeec54ad2214d46478b8ecd))
- **ci**: send PostgreSQL test queries as UTF-8 bytes ([6b9788f](https://github.com/rvben/yamlbase/commit/6b9788f02f227d5888661f66b1cfcfcba19c9791))
- **ci**: repair YAMLbase audit and cross-platform checks ([6a41b1d](https://github.com/rvben/yamlbase/commit/6a41b1d1fd96e54c117261e999fc855ccb9c694b))
- **deps**: remove vulnerable binlog dependencies and update crypto runtime crates ([bf4bcd1](https://github.com/rvben/yamlbase/commit/bf4bcd16f4eff863566cee0502b8afd6077e5e55))
- **sql**: repair date functions, joins and MySQL protocol compatibility ([70eab19](https://github.com/rvben/yamlbase/commit/70eab1963d592630498a6810ac261f2a8ee0d506))
- **ci**: repair checks and run SQL benchmarks locally ([4cf4f04](https://github.com/rvben/yamlbase/commit/4cf4f048bd580387b49a17e0efc39d1f21eebba5))
- **make**: declare check target phony ([4554cd4](https://github.com/rvben/yamlbase/commit/4554cd4d0aca3998e92e3d97aa1dea42c8a46820))

## [0.7.2] - 2025-08-19

### Added
- **MySQL Catalog Support**
  - Complete MySQL INFORMATION_SCHEMA implementation
  - Support for INFORMATION_SCHEMA.TABLES, COLUMNS, SCHEMATA, KEY_COLUMN_USAGE
  - Foreign key constraint introspection for ORMs
  - Full SQLAlchemy and ORM compatibility for MySQL protocol

### Fixed
- Hot reload test timeout issues  
- Query truncation in logging preserves proper ellipsis formatting
- VERSION() function test expectations corrected
- Derived table column name handling
- Test assertions updated to document correct behavior

## [0.7.1] - 2025-08-18

### Added
- **PostgreSQL Catalog Support**
  - Complete PostgreSQL catalog implementation (pg_catalog, information_schema)
  - Full ORM introspection support
  - Foreign key constraint tracking
  - Support for pg_class, pg_attribute, pg_namespace, pg_type system tables

### Fixed
- PostgreSQL extended protocol prepared statement handling
- Binary parameter binding in extended protocol
- Portal management for multi-statement execution

## [0.7.0] - 2025-08-17

### Added
- **MySQL Protocol Enhancement (50% → 95% compatibility)**
  - Complete MySQL wire protocol implementation with stability improvements
  - SHOW FULL TABLES and SHOW CREATE TABLE for SQLAlchemy support
  - MySQL binary protocol foundation for prepared statements
  - 30+ MySQL-specific functions (IFNULL, DATE_FORMAT, FIND_IN_SET, etc.)
  - MySQL system variables support (@@version, @@sql_mode, etc.)
  - SQLAlchemy table reflection and manual table definitions support

- **Developer Experience Improvements (Phase 1)**
  - **Hot Reload with File Watching**
    - Automatic YAML file change detection
    - Graceful database reload without dropping connections
    - Debouncing to prevent multiple reloads
    - Schema compatibility validation
  - **Enhanced Error Messages**
    - Precise error location with line and column numbers
    - Visual pointers to problematic SQL code
    - Smart suggestions for common mistakes
    - Levenshtein distance for typo detection
    - Shows available tables and columns
  - **Query Logging and Analytics**
    - Configurable query logging to file or memory
    - Execution time tracking and slow query detection
    - Query statistics and performance reports
    - Export capabilities to JSON

### Fixed
- **Critical Stability Issues**
  - Type coercion between strings and numeric types
  - Safe numeric parsing preventing scientific notation crashes
  - Date validation with leap year support
  - Cross-type comparisons in WHERE clauses
  - Debug logging converted to trace level for production use
  - Edge cases in decimal/float conversions

### Changed
- **SQL Engine Enhancements**
  - Improved type system with comprehensive coercion support
  - Enhanced NULL handling in comparisons
  - Better overflow detection for numeric types
  - String-to-numeric conversion in YAML parser

### Performance
- MySQL concurrent connections: 20/20 successful (previously failing)
- Edge case pass rate: 90% PostgreSQL, 85% MySQL
- Average response time: 3.95ms (maintained excellent performance)

## [0.5.0] - 2025-08-06

### Added
- **Teradata Protocol Support** - Native Teradata wire protocol implementation
  - Parcel-based messaging system for Teradata client compatibility
  - TD2 authentication mechanism with username/password support
  - Comprehensive Teradata SQL dialect translation layer
  - Support for Teradata-specific SQL syntax:
    - `SEL` as alias for `SELECT`
    - Date/time literals: `DATE '2024-01-01'`, `TIMESTAMP '2024-01-01 12:00:00'`
    - `SAMPLE` clause for result limiting
    - `MOD` operator and `**` for exponentiation
  - Teradata SQL functions:
    - `ADD_MONTHS()` - Add months to a date
    - `LAST_DAY()` - Get last day of month
    - `EXTRACT()` - Extract date components
    - `TRUNC()` - Truncate dates
    - `ZEROIFNULL()` and `NULLIFZERO()` - Null handling functions
  - System table emulation:
    - `DBC.Tables` and `DBC.Columns` queries
    - `HELP TABLE` and `SHOW TABLE` commands
- Comprehensive test suite for Teradata protocol (`examples/teradata_example.py`)
- Full documentation for Teradata protocol usage (`docs/TERADATA_PROTOCOL.md`)
- Enterprise example database schema (`examples/enterprise.yaml`)

### Changed
- Updated protocol selection to include `teradata` option
- Enhanced connection handling for protocol-specific implementations
- Improved SQL translation architecture to support multiple dialects

### Technical Details
- Teradata default port: 1025
- Compatible with teradatasql Python driver and BTEQ
- Protocol translation layer leverages existing PostgreSQL SQL engine
- Authentication using TD2 mechanism (cleartext password)

## [0.4.14](https://github.com/rvben/yamlbase/releases/tag/v0.4.14) - 2025-08-06

### Added
- **Complete SQL Test Suite**:
  - 12 tests covering enterprise SQL patterns
  - Complete enterprise query pattern support
  - RECURSIVE CTE support with complex hierarchies
  - CASE expressions in JOIN conditions
  - Date format validation and error handling
  - Complex nested AND/OR conditions
  - Date functions and operations in CTEs
  - EXISTS subqueries with complex conditions
  - COALESCE and NULL handling
  - Window functions support (with graceful degradation)
  - CTE materialization consistency
  - Large IN list performance optimization
  - Error recovery and connection stability
- **Generic SQL Compatibility**:
  - Sanitization of all proprietary references
  - Generic table names (projects, project_allocations)
  - SQL patterns without vendor lock-in
  - Compatibility with project management systems
  - Resource allocation system patterns

### Fixed
- **COALESCE Function Complete Support**:
  - Fixed COALESCE evaluation in CTE contexts
  - Fixed NULL handling in complex JOIN conditions
  - Proper NULL coalescing in SELECT projections
- **Query Compatibility**:
  - Fixed complex SQL patterns
  - Fixed RECURSIVE CTE column qualification
  - Fixed CASE expressions in complex JOIN conditions
  - Fixed date arithmetic in CTE operations

### Changed
- **Codebase Sanitization**:
  - Removed all proprietary references from codebase
  - Converted to generic naming conventions
  - Enhanced test coverage for real-world scenarios
- **Test Pass Rate**: All tests now pass consistently

### Developer Experience
- Test suite validates compatibility
- Comprehensive error handling and recovery
- Generic naming conventions for broad adoption
- SQL feature coverage for business applications

## [0.4.13](https://github.com/rvben/yamlbase/releases/tag/v0.4.13) - 2025-08-06

### Fixed
- Updated production readiness tests from 0.4.13 version to use generic table names
- Fixed proprietary table references in test suite

## [0.4.12](https://github.com/rvben/yamlbase/releases/tag/v0.4.12) - 2025-08-05

### Added
- **DISTINCT ON Support** (PostgreSQL-specific feature):
  - Support for DISTINCT ON clause to keep only the first row for each unique combination of specified columns
  - Works with single and multiple columns in DISTINCT ON expression list
  - Supports expressions in DISTINCT ON including EXTRACT and boolean comparisons
  - Compatible with WHERE clauses and complex expressions in SELECT projections
  - Added comparison operators (>, <, =, !=, >=, <=) to get_expr_value for boolean expressions

### Fixed
- **Regression Fix: Complex WHERE Clauses in JOINed Queries**:
  - Fixed 0.4.11 regression where complex WHERE clauses with NOT IN failed in JOINed queries
  - Added case-insensitive column name lookup for compound identifiers (table.column) in JOINs
  - Added support for BinaryOp and InList expressions in joined query WHERE evaluation
  - Added cross-type numeric comparisons (Decimal vs Integer) in compare_values
  - Restored compatibility with enterprise SQL patterns from 0.4.10

## [0.4.11](https://github.com/rvben/yamlbase/releases/tag/v0.4.11) - 2025-08-05

### Added
- **NOT IN Expressions in CTE Context**:
  - Full support for NOT IN expressions within CTE WHERE clauses  
  - Support for NOT IN expressions as boolean values in SELECT projections
  - Handles both simple value lists and complex expressions in NOT IN
  - Works with compound identifiers (table.column syntax)
- **Wildcard Projections in CTE Context**:
  - Support for SELECT * within CTE definitions
  - Support for qualified wildcards (table.*) in CTE definitions
  - Proper column name resolution when selecting from CTEs that use wildcards
  - Fixed table alias handling for qualified wildcards (e.g., a.*)
  - Support for compound identifiers (table.column) in SELECT projections

### Fixed
- Fixed column name resolution when CTEs use wildcard projections
- Fixed qualified wildcard expansion to properly handle table aliases
- Added case-insensitive column name matching for CTE projections
- Fixed compound identifier handling in regular SELECT projections

### Changed
- Enhanced extract_columns to accept table alias information for proper wildcard resolution
- Improved CTE column name handling to strip table prefixes when storing results
- Enhanced SQL compatibility for enterprise query patterns

## [0.4.10](https://github.com/rvben/yamlbase/releases/tag/v0.4.10) - 2025-08-05

### Added
- **BETWEEN Expressions with CTE Cross-References**:
  - Full support for BETWEEN expressions that reference columns from cross-referenced CTEs within CTE WHERE clauses
  - Support for complex WHERE conditions combining BETWEEN with AND/OR operators in CTE contexts
  - Added comparison operators (=, !=, <, <=, >, >=) support in CTE expression evaluation
  - Added support for parenthesized (nested) expressions in CTE WHERE clauses
  - Supports complex enterprise SQL query patterns

### Fixed
- CTE expression evaluator now properly handles BETWEEN, comparison operators, and nested expressions
- Fixed "Expression Between {...} not supported in CTE context" error when using BETWEEN with CTE cross-references

### Changed
- Enhanced CTE expression evaluation to support SQL operators needed for enterprise queries
- Supports complex analytical query patterns used in business applications

## [0.4.9](https://github.com/rvben/yamlbase/releases/tag/v0.4.9) - 2025-08-05

### Added
- **Subqueries in FROM Clause (Derived Tables)**:
  - Full support for subqueries used as tables in FROM clause with aliases
  - Nested derived tables support (subqueries within subqueries)
  - Derived tables in JOIN operations
  - Mix real database tables with virtual tables from subquery results
  - Support for aggregations and complex expressions in derived tables
- **Anonymous Authentication Mode**:
  - Added `--allow-anonymous` CLI flag for development/testing environments
  - When enabled, accepts any username/password combination
  - Useful for quick testing without authentication setup

### Fixed
- BigInt type compatibility for aggregate functions returning large integer values
- Proper handling of recursive async function calls in subquery execution

### Changed
- Enhanced SQL compatibility to support more complex query patterns
- Improved query executor to handle mixed real and virtual tables seamlessly

## [0.4.8](https://github.com/rvben/yamlbase/releases/tag/v0.4.8) - 2025-08-04

### Added
- **CTE Cross-References Support**:
  - CTEs can now reference other CTEs in CROSS JOIN operations
  - Fixed "Table not found" errors when CTEs reference other CTEs in JOIN clauses
  - Enhanced CTE reference detection to check both FROM and JOIN clauses
- **UNION ALL with CTE Results**:
  - Main queries can now use UNION ALL to combine results from multiple CTEs
  - Support for SetExpr::SetOperation in queries with CTEs
  - Proper column type handling for UNION operations with CTE results
- **Complex Binary Operations in CTE Context**:
  - Full support for BETWEEN, NOT IN, and other complex operators within CTEs
  - All binary operations now work correctly in CTE definitions and references

### Fixed
- CTE references in CROSS JOIN now properly resolve to CTE results instead of throwing "Table not found" errors
- UNION ALL operations in main queries with CTEs now execute correctly instead of returning "Only SELECT queries are supported with CTEs"

### Changed
- Improved SQL compatibility for complex enterprise queries using CTEs
- Enhanced CTE execution engine to handle more sophisticated query patterns

## [0.4.7](https://github.com/rvben/yamlbase/releases/tag/v0.4.7) - 2025-08-04

### Added
- **Complex JOIN Conditions Support**:
  - Multiple AND conditions in JOIN clauses (e.g., `ON t1.id = t2.parent_id AND t2.status = 'Active' AND t2.version = 'Published'`)
  - NOT IN expressions in JOIN conditions (e.g., `ON ... AND t2.status NOT IN ('Cancelled', 'Closed')`)
  - Fixed table alias resolution for self-joins
  - Async evaluation of IN/NOT IN expressions to prevent runtime deadlocks
  - Proper logical operator (AND/OR) evaluation in JOIN conditions

### Fixed
- Runtime hang when using NOT IN expressions in queries
- "Binary operator not supported in constant expressions" error for complex JOIN conditions
- Table alias resolution in self-joins now correctly distinguishes between different instances of the same table

## [0.4.6](https://github.com/rvben/yamlbase/releases/tag/v0.4.6) - 2025-08-04

### Changed
- **CI/CD Improvements**:
  - Simplified Docker build process to use `cargo install` from crates.io
  - Updated GitHub Actions to use `macos-14` explicitly (preparing for macOS 15 migration)
  - Docker images now built using published crates instead of compiling from source

### Internal
- Improved release pipeline efficiency
- Reduced Docker image build time

## [0.4.5](https://github.com/rvben/yamlbase/releases/tag/v0.4.5) - 2025-08-04

### Added
- **Date Arithmetic Support**:
  - Basic date arithmetic operations: DATE + INTEGER, INTEGER + DATE
  - Date subtraction: DATE - INTEGER (returns date N days ago)
  - Date difference: DATE - DATE (returns number of days between dates)
  - Full support for date arithmetic in SELECT, WHERE, and CTE expressions
  - Compatible with enterprise SQL patterns for date calculations

### Changed
- **Function Return Types**:
  - ADD_MONTHS now returns Value::Date instead of Value::Text for proper date arithmetic
  - LAST_DAY now returns Value::Date instead of Value::Text for proper date arithmetic

### Fixed
- Subquery performance optimization: Fixed performance regression where subqueries were creating new threads
  - Subquery execution time improved from 479ms to 8ms (58x faster)
  - Implemented async expression evaluation to eliminate thread spawning overhead

## [0.4.4](https://github.com/rvben/yamlbase/releases/tag/v0.4.4) - 2025-08-04

### Added
- **Window Functions Support**:
  - ROW_NUMBER() - Sequential row numbering
  - RANK() - Ranking with ties
  - PARTITION BY clause for grouping within window functions
  - Comprehensive parsing and execution for window specifications
- **SQLAlchemy Compatibility**:
  - Full support for SQLAlchemy connection initialization
  - Proper handling of transaction commands (BEGIN, COMMIT, ROLLBACK)
  - Compatible with both PostgreSQL (psycopg2) and MySQL (PyMySQL) drivers
  - Transparent handling of SQLAlchemy's connection pooling behavior
- **LEFT JOIN Protocol Enhancement**:
  - Fixed protocol synchronization for LEFT JOIN queries
  - Proper NULL handling for unmatched rows

### Fixed
- MySQL protocol "Command Out of Sync" error with SQLAlchemy
- Protocol synchronization issues with LEFT JOIN operations
- Window function type compatibility with sqlparser 0.52

### Changed
- Enhanced MySQL protocol to properly handle transaction commands
- Improved SQL compatibility for ORM frameworks

## [0.3.0](https://github.com/rvben/yamlbase/releases/tag/v0.3.0) - 2025-07-22

### Added
- **Advanced SQL Features**:
  - Subquery support for IN/NOT IN operators (e.g., `WHERE id IN (SELECT ...)`
  - EXISTS and NOT EXISTS subqueries for complex filtering
  - UNION, INTERSECT, and EXCEPT set operations with proper duplicate handling
  - BETWEEN operator for range comparisons
  - Enhanced date/time functions:
    - Extended EXTRACT function with fields: QUARTER, WEEK, DOW, DOY, CENTURY, DECADE, EPOCH, and more
    - DATE_PART function as PostgreSQL-compatible alias for EXTRACT
  - Math functions: ROUND, CEIL/CEILING, FLOOR, ABS, MOD
  - String functions: LEFT, RIGHT, POSITION, CONCAT
  - Improved function evaluation in different contexts (SELECT, WHERE, expressions)

### Fixed
- PostgreSQL protocol SUM aggregate function type encoding (was returning TEXT, now correctly returns DOUBLE)
- Set operation (UNION/INTERSECT/EXCEPT) column type inference
- Function implementations now work correctly in all SQL contexts

### Changed
- Expanded SQL compatibility for complex queries
- Improved type handling for aggregate functions in PostgreSQL protocol

## [0.2.0](https://github.com/rvben/yamlbase/releases/tag/v0.2.0) - 2025-07-15

### Added
- **Enhanced SQL Support** for enterprise applications:
  - SQLAlchemy compatibility with `SELECT VERSION()` and transaction command support (START TRANSACTION, COMMIT, ROLLBACK)
  - Full JOIN support including INNER, LEFT, and CROSS JOINs with proper table aliasing
  - Comprehensive date function support:
    - Basic: `CURRENT_DATE`, `NOW()`
    - Advanced: `ADD_MONTHS()`, `EXTRACT()`, `LAST_DAY()`
  - Enhanced aggregate functions:
    - `COUNT(DISTINCT column)` for unique value counting
    - `AVG()`, `MIN()`, `MAX()` with proper NULL handling
  - Complex WHERE clause operators including `NOT IN` and nested conditions
  - Partial CTE/WITH clause support (parsing implemented, execution pending)
- Comprehensive test coverage for all new SQL features
- Upgraded to **Rust 2024 edition** with minimum Rust version 1.85

### Fixed
- Clippy warnings in SQL executor code
- Excessive debug output in integration tests

### Changed
- Improved SQL query execution performance with optimized expression evaluation
- Better error messages for unsupported SQL features

## [0.1.0](https://github.com/rvben/yamlbase/releases/tag/v0.1.0) - 2025-06-17

### Added
- **PostgreSQL Extended Query Protocol** support for prepared statements and parameterized queries
  - Parse, Bind, Describe, Execute, and Sync message handling
  - Portal and statement management for efficient query execution
  - Proper handling of binary and text parameter formats
  - Full compatibility with PostgreSQL client libraries using extended protocol
- **MySQL 8.0+ Authentication** with caching_sha2_password support
  - Implementation of MySQL's default authentication method since version 8.0
  - RSA public key exchange for secure password transmission
  - Fast authentication path for cached credentials
  - Backward compatibility with mysql_native_password
- **SELECT constant FROM table** syntax support (e.g., `SELECT 1 FROM users`)
  - Commonly used pattern for health checks and connection testing
  - Proper handling of constant expressions in presence of FROM clause
- Comprehensive **fuzz testing** infrastructure for all parsers
  - SQL parser fuzzing to ensure robustness
  - YAML parser fuzzing for configuration safety
  - MySQL protocol fuzzing for security
  - Filter parser fuzzing with UTF-8 boundary fixes
- Enhanced **integration testing** with real database clients
  - PostgreSQL extended protocol flow tests
  - MySQL 8.0+ authentication tests
  - Parameter parsing and binding tests
  - Debug utilities for protocol development

### Fixed
- Critical compatibility issues with real PostgreSQL and MySQL clients
- Protocol message handling for complex query flows
- Binary parameter encoding/decoding in PostgreSQL extended protocol
- Connection state management for prepared statements
- UTF-8 boundary crashes in filter parsing (discovered via fuzzing)

### Changed
- Significant internal refactoring to support stateful protocol features
- Improved error handling and protocol compliance
- Better separation of simple and extended protocol paths
- Enhanced debug logging for protocol troubleshooting

### Developer Experience
- Added example files for new protocol features
- Comprehensive test coverage for authentication flows
- Integration test scripts for real client testing
- Debug tools for protocol message inspection

## [0.0.6](https://github.com/rvben/yamlbase/releases/tag/v0.0.6) - 2025-06-15

### Added
- Enhanced SQL support for standard SQL functionality:
  - IN and NOT IN operators for list comparisons
  - LIKE and NOT LIKE operators with % and _ wildcards
  - Support for regex special character escaping in LIKE patterns
  - Proper handling of nested expressions with parentheses
  - SELECT without FROM clause for constant expressions (e.g., `SELECT 1`, `SELECT 'hello' AS greeting`)
  - Arithmetic operations in SELECT expressions
- Comprehensive fuzz testing infrastructure using cargo-fuzz
- CI/CD improvements:
  - Unified Makefile-based approach for all CI/CD operations
  - Multi-platform Docker builds using buildx
  - Simplified Docker build process with in-container compilation
- Improved MySQL protocol compatibility:
  - Added EOF packets after column definitions for better client compatibility
  - Enhanced debug logging for protocol troubleshooting

### Fixed
- Critical UTF-8 boundary crash in filter parser discovered through fuzz testing
- MySQL protocol test updated to handle EOF packets correctly

### Changed
- CI/CD workflows now use make targets exclusively, following the principle that all CI actions must be runnable locally
- Docker images now build from source inside containers for better multi-platform support
- Removed obsolete Dockerfile.release files and related make targets

### Developer Experience
- Added comprehensive CI/CD documentation guide
- Improved test infrastructure with better MySQL protocol handling
- Enhanced debugging with more detailed protocol logging

## [0.0.5](https://github.com/rvben/yamlbase/releases/tag/v0.0.5) - 2025-06-13

### Fixed
- Fixed MySQL protocol to support `SET NAMES` command sent by mysql-connector-python and other MySQL clients during connection initialization
- Server now properly handles various SET commands (SET NAMES, SET CHARACTER SET, SET SESSION variables) by acknowledging them with OK response

### Added
- Comprehensive test coverage for MySQL protocol edge cases:
  - SET NAMES command variations and character sets
  - SET SESSION variables commonly used by MySQL clients
  - MySQL protocol command handling (COM_INIT_DB, COM_PING, unknown commands)
  - Query edge cases (comments, special characters, case sensitivity)
  - MySQL system variables (@@version, @@sql_mode, etc.)

### Improved
- MySQL protocol compatibility with standard MySQL client libraries
- Error handling for unsupported MySQL protocol commands

## [0.0.4](https://github.com/rvben/yamlbase/releases/tag/v0.0.4) - 2025-06-12

### Added
- Comprehensive test coverage for authentication features
  - Integration tests for PostgreSQL YAML authentication
  - Integration tests for MySQL YAML authentication
  - Unit tests for YAML auth config parsing
  - Unit tests for server auth override behavior
  - Tests for PostgreSQL SSL negotiation handling
  - Async safety tests to prevent blocking operations
- Example YAML file demonstrating authentication configuration (`examples/database_with_auth.yaml`)
- GitHub Actions CI workflow for automated testing
- CONTRIBUTING.md guidelines for contributors

### Improved
- Test infrastructure with better organization and coverage
- Documentation for authentication features in README

### Developer Experience
- Added test utilities for easier testing of new features
- Improved error messages for authentication failures

## [0.0.3](https://github.com/rvben/yamlbase/releases/tag/v0.0.3) - 2025-06-12

### Added
- YAML-based authentication configuration allowing per-database credentials
- Support for specifying username and password directly in YAML files
- Authentication settings in YAML override command-line arguments

### Fixed
- Fixed PostgreSQL authentication to use clear text password instead of MD5
- Fixed username parsing issue after SSL negotiation in PostgreSQL protocol

### Changed
- Authentication changes require server restart (not hot-reloadable for security)

## [0.0.2](https://github.com/rvben/yamlbase/releases/tag/v0.0.2) - 2025-06-12

### Fixed
- Fixed panic when connections were made to the server due to `blocking_read()` in async context
- Removed blocking calls in PostgreSQL and MySQL protocol handlers

### Added
- Docker build targets in Makefile for easier local builds and releases
- Support for building and pushing Docker images to GitHub Container Registry

## [0.0.1](https://github.com/rvben/yamlbase/releases/tag/v0.0.1) - 2025-06-11

### Added
- Initial release of yamlbase
- PostgreSQL wire protocol support for authentic PostgreSQL client compatibility
- MySQL wire protocol support for MySQL client compatibility
- YAML-based database definition with schema validation
- Support for common SQL data types: INTEGER, VARCHAR, TEXT, TIMESTAMP, BOOLEAN, DECIMAL, etc.
- SELECT query support with WHERE, ORDER BY, and LIMIT clauses
- Basic expression evaluation in WHERE clauses
- Hot-reload functionality for development workflows
- Configurable authentication (username/password)
- Command-line interface with multiple options
- Docker support with minimal container images
- Integration examples for Python, Node.js, and Go
- Comprehensive test suite and benchmarks

### Features
- Define database schema and data in simple YAML files
- Serve data over standard SQL protocols (PostgreSQL and MySQL)
- Suitable for local development and testing
- Minimal resource usage and fast startup
- Cross-platform support (Linux, macOS, Windows)

### Known Limitations
- Read-only operations (no INSERT/UPDATE/DELETE support)
- No transaction support
- Basic SQL feature set
- No indexes beyond primary keys
- SQL Server protocol not yet implemented
