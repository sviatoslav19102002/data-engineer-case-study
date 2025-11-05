# Open Questions and Answers

## Solution Industrialization
**Question**: What steps are missing to industrialize such solution further?

**Answer**:
1. **Infrastructure as Code (IaC)**:
   - Terraform scripts for infrastructure provisioning
   - Environment configuration templates
   - CI/CD pipeline definitions

2. **Data Quality Framework**:
   - Automated data quality checks
   - Data validation rules
   - Exception handling and alerting

3. **Monitoring and Observability**:
   - Metrics collection
   - Performance monitoring
   - Cost tracking
   - Alerting system

4. **Documentation and Governance**:
   - Data dictionary
   - Data lineage documentation
   - Access control policies
   - Compliance documentation

5. **Testing Framework**:
   - Unit tests
   - Integration tests
   - Data quality tests
   - Performance tests

## DBT-Core Implementation

**Question**: If the solution was implemented in dbt-core, how would the overall architecture change? Would there be another cloud resources needed?

**Answer**:
1. **Architectural Changes**:
   - Replace Databricks notebooks with dbt models
   - Implement staging, intermediate, and mart layers in dbt
   - Use dbt tests for data quality checks
   - Leverage dbt documentation for data lineage

2. **Additional Cloud Resources**:
   - Storage bucket for dbt logs and artifacts
   - Compute instance for running dbt Core
   - CI/CD pipeline resources
   - Version control system integration

**Question**: What would implementation in dbt-core bring to the project? What would be the upsides and downsides?

**Answer**:
### Upsides:
1. **Development Experience**:
   - Version control native
   - Modular development
   - Built-in testing framework
   - Automated documentation

2. **Maintainability**:
   - Clear dependency management
   - Reusable macros
   - Standardized project structure
   - Better collaboration features

3. **Governance**:
   - Built-in data lineage
   - Automated documentation
   - Test coverage metrics

### Downsides:
1. **Technical Limitations**:
   - Limited to SQL transformations
   - Complex transformations may be harder
   - Less flexible than pure Python/Spark
   - Performance overhead for large datasets

2. **Operational Complexity**:
   - Additional tool to maintain
   - Team training required
   - Integration complexity with existing tools

## Implementation Effort

**Question**: Please estimate the effort you'd request to implement the solution in dbt-core.

**Answer**:
### Estimated Timeline: 2-3 Weeks

1. **Week 1: Setup and Initial Implementation (5 days)**
   - Environment setup (1 day)
   - Project structure and configuration (1 day)
   - Core models implementation (3 days)

2. **Week 2: Testing and Documentation (5 days)**
   - Data quality tests (2 days)
   - Documentation (1 day)
   - CI/CD pipeline setup (2 days)

3. **Week 3: Optimization and Handover (5 days)**
   - Performance optimization (2 days)
   - Knowledge transfer (1 day)
   - Final testing and fixes (2 days)

### Resource Requirements:
- 1 Senior Data Engineer
- 1 Data Analyst (part-time)
- DevOps support (as needed)