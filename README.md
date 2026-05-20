# 🌍 Global COVID-19 Analytics Pipeline using PySpark

A comprehensive data engineering and analytics project that processes, transforms, and analyzes COVID-19 data from multiple sources using **PySpark**, **Spark SQL**, and advanced data visualization techniques.

**Tech Stack:** PySpark · Spark SQL · Matplotlib · Plotly · Pandas · NumPy

---

## 📋 Project Overview

This project implements an **end-to-end COVID-19 data analytics pipeline** that demonstrates:

- **ETL (Extract, Transform, Load)** workflows
- **Large-scale data processing** with PySpark
- **Data cleaning and normalization** techniques
- **Statistical and temporal analysis** of pandemic trends
- **Geographic clustering** and visualization
- **Advanced feature engineering** for risk assessment
- **Multi-source data integration** and validation

The pipeline processes **6 comprehensive datasets** containing over **1M+ records** of COVID-19 statistics across countries, time periods, and geographic regions.

---

## 📁 Project Structure

```
covid19_pyspark_pipeline/
├── data/                          # Input data files (6 CSV files)
│   ├── full_grouped.csv           # Aggregated daily data by country/region
│   ├── covid_19_clean_complete.csv # Complete historical daily records
│   ├── country_wise_latest.csv    # Latest country-level statistics
│   ├── day_wise.csv               # Global daily aggregates
│   ├── usa_county_wise.csv        # USA county-level breakdown
│   └── worldometer_data.csv       # Population and additional metrics
├── outputs/                       # Generated analysis outputs
│   ├── parquet/                   # Optimized columnar format files
│   └── csv/                       # Exported CSV analytics tables
├── covid19_pyspark_pipeline.ipynb # Main analysis notebook
├── requirements.txt               # Python dependencies
└── README.md                      # This file
```

---

## 🔧 Installation & Setup

### Prerequisites

- Python 3.8+
- Java (required for PySpark)
- 4GB RAM (recommended)

### Installation Steps

1. **Clone or download the project:**
   ```bash
   cd COVID19_Analytics
   ```

2. **Install dependencies:**
   ```bash
   pip install -r requirements.txt
   ```

   The `requirements.txt` includes:
   - `pyspark==3.5.3` — Distributed computing framework
   - `pandas>=2.0.0` — Data manipulation
   - `numpy>=1.26.0` — Numerical computing
   - `matplotlib>=3.8.0` — Static plotting
   - `plotly>=5.18.0` — Interactive visualizations
   - `pyarrow>=14.0.0` — Columnar data format
   - `ipykernel>=6.29.0` — Jupyter kernel support

3. **Launch Jupyter Notebook:**
   ```bash
   jupyter notebook covid19_pyspark_pipeline.ipynb
   ```

---

## 📊 Datasets

| Dataset | Rows | Columns | Description |
|---------|------|---------|-------------|
| **full_grouped.csv** | ~200K | 10 | Daily country-region aggregates with confirmed/deaths/recovered |
| **covid_19_clean_complete.csv** | ~600K | 8 | Complete historical daily data with lat/long coordinates |
| **country_wise_latest.csv** | ~190 | 6 | Latest snapshot of confirmed, deaths, recovered, active per country |
| **day_wise.csv** | ~600 | 5 | Global daily summaries (new cases, new deaths) |
| **usa_county_wise.csv** | ~3K | 7 | USA county-level breakdown by state and admin region |
| **worldometer_data.csv** | ~190 | 16 | Population, GDP, and other socioeconomic indicators |

---

## 🚀 Main Features & Modules

The notebook is organized into **10 analytical modules**, each addressing specific COVID-19 analytics challenges:

### **Module 1: Data Loading & Schema Handling**
- Load all 6 CSV files with automatic schema inference
- Display dataset dimensions and schema information
- **Task 1:** Load all datasets and verify data integrity

### **Module 2: Data Cleaning**
- Handle missing `Province/State` values
- Fill null numeric values in confirmed/deaths/recovered
- Generate null-count reports by country
- **Task 2:** Clean missing data and generate quality reports

### **Module 3: Temporal Analysis**
- Analyze case trends over time
- Compute cumulative statistics
- Identify outbreak phases
- **Tasks 3-4:** Time-series trend analysis and growth rate calculations

### **Module 4: Statistical Analysis**
- Compute mortality and recovery rates
- Calculate severity metrics
- Perform population-level statistics
- **Tasks 5-7:** Rate calculations and statistical summaries

### **Module 5: Rank Analysis**
- Identify top affected countries
- Rank countries by various metrics (confirmed, deaths, recovered)
- Analyze regional comparisons
- **Tasks 8-12:** Ranking and country-wise daily case increases

### **Module 6: Join Operations**
- Compare data sources (country_wise vs worldometer)
- Validate data consistency across datasets
- Join country-level data with population metrics
- **Tasks 13-14:** Cross-dataset joins and infection rate calculations

### **Module 7: Geographic Analysis**
- USA state-wise case distribution
- Latitude-longitude based clustering
- Generate geographic heatmaps
- **Tasks 15-16:** Geographic visualizations and state-level aggregations

### **Module 8: Advanced Analytical Tasks**
- Recovery rate analysis (best/worst performing countries)
- Active case burden assessment
- Identify pandemic peaks in new cases and deaths
- **Tasks 17-19:** Recovery rates, active burdens, and peak identification

### **Module 9: Feature Engineering**
- Create severity categories (Low, Medium, High, Critical)
- Generate risk indicators
- Build composite metrics
- **Task 20:** Severity classification and distribution

### **Module 10: End-to-End Pipeline**
- Full ETL workflow demonstration
- Data extraction, transformation, and aggregation
- Master dataset creation with enriched features
- Analytics table generation
- **Task 21:** Complete mini-pipeline with intermediate outputs

---

## 📈 Key Analyses & Visualizations

The notebook generates **20+ analytical tasks** with interactive and static visualizations:

| Task | Output | Visualization |
|------|--------|-----------------|
| **Task 8** | Top 10 countries by confirmed cases | Horizontal bar chart |
| **Task 9** | Top 10 countries by deaths | Horizontal bar chart |
| **Task 12** | Daily case increase for top 3 countries | Line chart with trends |
| **Task 14** | Population vs Total Cases | Interactive bubble chart (Plotly) |
| **Task 15** | USA state-wise case distribution | Horizontal bar chart (top 20 states) |
| **Task 16** | Global case clusters (Lat/Long) | Geographic scatter plot |
| **Task 17** | Country recovery rates | Side-by-side bar charts (best/worst) |
| **Task 19** | Global pandemic peaks | Annotated time-series line chart |
| **Task 20** | Severity distribution | Pie chart by country |

**Output Formats:**
- High-resolution PNG charts (saved to `outputs/`)
- Interactive Plotly visualizations (displayed in notebook)
- Statistical summaries printed to console

---

## 🛠️ Spark Configuration

The notebook configures PySpark with optimized settings for your machine:

```python
spark = (
    SparkSession.builder
    .appName("Global_COVID19_Analytics_Pipeline")
    .config("spark.sql.legacy.timeParserPolicy", "LEGACY")
    .config("spark.sql.adaptive.enabled", "true")
    .config("spark.driver.memory", "4g")
    .config("spark.sql.shuffle.partitions", "8")
    .master("local[*]")
    .getOrCreate()
)
```

**Configuration Details:**
- **Driver Memory:** 4GB (adjust based on your system)
- **Shuffle Partitions:** 8 (optimized for local execution)
- **Adaptive Execution:** Enabled for query optimization
- **Master:** `local[*]` (uses all available cores)

---

## 📦 Output Files

The pipeline generates outputs in two formats:

### **CSV Outputs** (`outputs/csv/`)
- `country_rankings.csv` — Top countries by various metrics
- `usa_state_summary.csv` — State-level aggregations
- `temporal_trends.csv` — Time-series data by country

### **Parquet Outputs** (`outputs/parquet/`)
- Optimized columnar format for big data processing
- Compressed storage (40-60% smaller than CSV)
- Fast read performance for subsequent analysis

### **PNG Charts** (`outputs/`)
- `task8_top_countries.png` — Top affected countries
- `task12_daily_increase.png` — Daily case trends
- `task15_usa_states.png` — USA state breakdown
- `task17_recovery_rate.png` — Recovery analysis
- `task19_peaks.png` — Pandemic peaks with annotations
- `task20_severity.png` — Severity distribution pie chart

---

## 🎯 Usage Examples

### **Run the Complete Pipeline**
Execute all cells in the notebook sequentially:
```
1. Run Environment Setup (installs dependencies)
2. Run Spark Session initialization
3. Run each module from Module 1-10
```

### **Focus on Specific Analysis**
Jump to any module to analyze specific aspects:
- For **temporal trends:** Go to Module 3
- For **geographic analysis:** Jump to Module 7
- For **risk assessment:** Check Module 8-9

### **Modify for Custom Queries**
The notebook uses PySpark SQL, making it easy to:
- Filter by specific countries or date ranges
- Aggregate by different geographic levels
- Create custom severity thresholds

**Example: Analyze specific country**
```python
usa_data = df_full.filter(F.col('Country/Region') == 'US')
usa_data.groupBy('Date').agg(F.sum('Confirmed')).show()
```

---

## 🔍 Data Quality & Validation

The pipeline includes multiple data quality checks:

1. **Schema Validation** — Automatic type inference and logging
2. **Null Value Reporting** — Country-wise null counts and distribution
3. **Cross-Dataset Comparison** — Validates consistency between sources
4. **Date Range Verification** — Ensures temporal continuity
5. **Geographic Validation** — Checks lat/long coordinates

---

## 📚 Technical Highlights

### **PySpark Features Used**
- **DataFrames & SQL** — Complex queries and transformations
- **Window Functions** — Lag operations for daily increase calculations
- **Aggregation & Grouping** — Multi-level grouping operations
- **Joins** — Inner, left, and cross joins for data integration
- **Schema Definition** — Explicit type definitions for data validation

### **Data Processing Techniques**
- **Fill-forward imputation** — Handle missing temporal data
- **Lag operations** — Calculate period-over-period changes
- **Conditional logic** — Create derived metrics (severity, infection rate)
- **Ranking** — Window-based ranking across groups
- **Date parsing** — Handle multiple date formats

---

## 🚨 Common Issues & Solutions

| Issue | Solution |
|-------|----------|
| **"Java not found" error** | Install Java Development Kit (JDK) and set JAVA_HOME environment variable |
| **"Spark session won't start"** | Increase driver memory: `--driver-memory 4g` |
| **"CSV not found" error** | Ensure `data/` folder contains all 6 CSV files |
| **Memory errors on large joins** | Reduce `spark.sql.shuffle.partitions` (default: 8) |
| **Slow execution** | Enable adaptive execution in Spark config (already enabled) |

---

## 📝 Notes

- **Notebook Status:** All cells are documented with clear section headers and task descriptions
- **Data Sources:** Public COVID-19 datasets from multiple tracking organizations
- **Execution Time:** Typically 2-5 minutes depending on system specs (local mode)
- **Visualization:** Both static (PNG) and interactive (Plotly) charts for comprehensive analysis

---

## 🔗 References

- [PySpark Documentation](https://spark.apache.org/docs/latest/api/python/)
- [Spark SQL Guide](https://spark.apache.org/docs/latest/sql-programming-guide.html)
- [Plotly Python Documentation](https://plotly.com/python/)
- [COVID-19 Data Sources](https://github.com/CSSEGISandData/COVID-19)

---

## 📄 License

This project is for educational purposes as part of Python/PySpark training.

---

## ✅ Checklist: Getting Started

- [ ] Install Python 3.8+
- [ ] Install Java (JDK 8+)
- [ ] Run `pip install -r requirements.txt`
- [ ] Verify all 6 CSV files are in `data/` folder
- [ ] Open and run the Jupyter notebook
- [ ] Check `outputs/` folder for generated charts
- [ ] Review console output for statistical summaries

---

**Happy Analyzing! 📊**
