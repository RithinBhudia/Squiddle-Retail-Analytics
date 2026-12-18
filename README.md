# Squiddle Retail Analytics

**Retail profitability and competitor pricing analysis using Microsoft Fabric, PySpark and Power BI.**

An end-to-end data engineering and analytics project developed as part of the iO-Sphere Data Industry Experience. The project combines historical sales data from a cycling retailer with live UK eBay marketplace listings to assess product investment opportunities.

## Business Objective

Which product should Squiddle prioritise for further investment?

The analysis focuses on three products: Men's Bib-Shorts, Women's Tights and Men's Sports Shorts. It challenges a proposed investment decision based on first-to-last-month profit growth by examining monthly profitability, competitor pricing and the reliability of the underlying sales data.

## Architecture

```text
Squiddle Sales CSV           eBay Browse API
        │                           │
        │                    OAuth 2.0 Authentication
        │                    Azure Key Vault
        │                           │
        ▼                           ▼
 Bronze Layer               Paginated API Ingestion
   Raw CSV                         JSON
        │                           │
        ▼                           ▼
 PySpark Validation         PySpark Transformation
        │                    Cleaning & Validation
        ▼                           │
 Silver Layer                       │
 Validated Sales                    │
        │                           │
        ▼                           ▼
 Gold: Target Sales         Gold: eBay Benchmark
        │                           │
        └─────────────┬─────────────┘
                      ▼
              Power BI Semantic Model
                      │
                      ▼
            Product Investment Dashboard
```

The project uses Microsoft Fabric and OneLake to implement a layered data architecture, combining historical retail sales with live marketplace pricing data. PySpark handles data transformation and validation, Delta Lake provides persistent storage, and Power BI delivers business insights.

## Technologies & Tools

| Technology | Application |
| --- | --- |
| Microsoft Fabric | Cloud analytics workspace and notebook execution |
| OneLake / Fabric Lakehouse | Data storage and analytical tables |
| Python and PySpark | API ingestion, transformation, validation and aggregation |
| Azure Key Vault | Secure retrieval of API credentials |
| eBay Browse API | UK marketplace pricing data |
| Delta Lake | Persistent Silver and Gold tables |
| Power BI and DAX | Semantic modelling and visualisation |
| Azure DevOps and GitHub | Version control of Fabric item definitions |

## Data Sources

- **Squiddle sales:** Historical simulated retail sales containing product attributes, unit costs, retail prices, order dates and quantities. The original dataset contains 21,145 records, of which 1,419 relate to the three products under analysis.
- **eBay listings:** UK marketplace asking prices retrieved through the Browse API in December 2026 using OAuth 2.0 authentication and paginated API requests.

## Data Engineering Workflow

### 1. Sales Validation

The sales notebook reads the source CSV from the Bronze layer, inspects the schema and record counts, checks missing values and investigates invalid costs, prices and fractional quantities.

The original quantities are retained rather than arbitrarily rounded or removed.

Gross profit is calculated using:

```
Gross Profit = (ProductPrice - ProductCost) × Quantity
```

### 2. API Ingestion and Competitor Benchmarking

The eBay ingestion notebook retrieves credentials securely from Azure Key Vault and authenticates using OAuth 2.0.

Nested JSON responses are transformed into structured Spark DataFrames and combined across the three search categories.

The cleaning and validation process includes:

- Paginated API extraction.
- Duplicate listing identification and removal.
- Product title and condition normalisation.
- Rule-based product relevance classification.
- Filtering for new products and valid GBP prices.
- Median, minimum and maximum price calculations.
- Comparable listing counts by product category.

### 3. Lakehouse Architecture

The project follows a Bronze, Silver and Gold architecture.

| Layer | Object | Purpose |
| --- | --- | --- |
| Bronze | `Files/bronze/squiddle_sales.csv` | Original sales data |
| Silver | `silver.sales_cleaned` | Profiled and validated sales data |
| Gold | `gold.target_sales` | Target-product sales, profit and quality flags |
| Gold | `gold.ebay_benchmark` | Aggregated competitor pricing metrics |

The eBay response data is transformed in memory before the final benchmark is written to the Gold layer.

## Key Findings

### Product Profitability

Women's Tights generate the highest reported average monthly gross profit, followed by Men's Bib-Shorts and Men's Sports Shorts.

However, differences in selling periods and substantial monthly fluctuations make first-to-last-month profit growth an unreliable standalone investment metric.

A comparison restricted to identical calendar months would further strengthen the analysis.

### Competitor Pricing

| Product | Squiddle Price | eBay Median Price | Comparable Listings |
| --- | ---: | ---: | ---: |
| Men's Bib-Shorts | £89.99 | £24.95 | 267 |
| Women's Tights | £74.99 | £21.49 | 467 |
| Men's Sports Shorts | £59.99 | £16.14 | 403 |

<img width="865" height="482" alt="image" src="https://github.com/user-attachments/assets/7ec0cb5d-2c14-4b86-9aeb-2a02b9c76708" />


A total of 1,137 comparable listings were identified.

Squiddle's retail prices substantially exceed eBay median asking prices, suggesting a potential opportunity to test more competitive pricing.

The median was selected to reduce the influence of extreme listing prices.

### Data Quality

| Product | Total Records | Fractional Records | Percentage Affected |
| --- | ---: | ---: | ---: |
| Women's Tights | 487 | 483 | 99.18% |
| Men's Bib-Shorts | 365 | 82 | 22.47% |
| Men's Sports Shorts | 567 | 0 | 0.00% |

<img width="1106" height="410" alt="image" src="https://github.com/user-attachments/assets/e1b8bf6f-cb00-41cd-8303-ded32aad8dda" />



Fractional quantities are unusual when selling individual clothing units. Approximately 99% of Women's Tights' reported gross profit is associated with records containing fractional quantities.

Although this does not establish that the data is incorrect, the quantities require further investigation before the reported profitability can be relied upon confidently.

## Business Recommendation

**Prioritise Men's Bib-Shorts for a controlled discount trial rather than committing all available investment.**

Men's Bib-Shorts demonstrate:

- Strong reported monthly profitability.
- Fewer fractional-quantity anomalies than Women's Tights.
- A substantial price gap relative to eBay marketplace listings.

A controlled discount trial would test whether increased sales volumes can compensate for lower unit margins.

Sales quantities should first be validated, with subsequent monitoring of sales volume, profit margins and incremental gross profit before expanding investment.

## Power BI Dashboard

An executive dashboard was developed to communicate the analysis and investment recommendation through four key visualisations:

- Average monthly gross profit by product.
- Monthly profitability trends.
- Squiddle retail prices versus eBay median asking prices.
- Percentage of sales records containing fractional quantities.

## Repository Structure

| Directory | Description |
| --- | --- |
| [`fabric/ebay_ingestion.Notebook/`](fabric/ebay_ingestion.Notebook/) | API authentication, ingestion, transformation and benchmarking |
| [`fabric/validate_sales.Notebook/`](fabric/validate_sales.Notebook/) | Sales validation and profit calculations |
| [`fabric/squiddle_lakehouse.Lakehouse/`](fabric/squiddle_lakehouse.Lakehouse/) | Lakehouse configuration |
| [`fabric/squiddle_transformations.Dataflow/`](fabric/squiddle_transformations.Dataflow/) | Initial Power Query transformations |
| [`fabric/ebay_vs_quiddle.SemanticModel/`](fabric/ebay_vs_quiddle.SemanticModel/) | Power BI semantic model and DAX measures |
| [`fabric/ebay_vs_quiddle.Report/`](fabric/ebay_vs_quiddle.Report/) | Power BI report definitions |

## Steps for the Project

1. Create a Microsoft Fabric workspace and schema-enabled Lakehouse.
2. Attach the Lakehouse to the Fabric notebooks.
3. Obtain an authorised copy of the Squiddle sales dataset and upload it to the Bronze layer.
4. Configure eBay production API credentials in Azure Key Vault.
5. Update the notebook's Key Vault references.
6. Execute the sales validation and eBay ingestion notebooks.
7. Configure the Power BI semantic model to connect to the Lakehouse SQL analytics endpoint.
8. Refresh the Power BI report.

The repository contains version-controlled Fabric item definitions rather than the underlying Lakehouse data. Live eBay results will vary over time.

## Limitations and Future Improvements

- eBay asking prices do not necessarily represent completed sales or account for differences in product quality and brand.
- Keyword-based product classification may include irrelevant listings.
- The paginated API extraction represents a bounded marketplace sample.
- Fractional sales quantities require further investigation.
- A common reporting-period filter would improve profitability comparisons.
- Future iterations could introduce scheduled pipeline execution, automated data quality monitoring and historical competitor pricing analysis.
