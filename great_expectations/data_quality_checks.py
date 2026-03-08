"""
great_expectations/data_quality_checks.py

Runs data quality checks on the Bronze layer Parquet files.
"""
import great_expectations as gx
import pandas as pd
from pathlib import Path
from datetime import datetime


def load_all_stocks(bronze_dir: str) -> pd.DataFrame:
    """Load all stock Parquet files into a single DataFrame."""
    bronze_path = Path(bronze_dir)
    all_files = list(bronze_path.glob("stocks/*/data.parquet"))
    print(f"Loading {len(all_files)} Parquet files...")
    dfs = []
    for f in all_files:
        df = pd.read_parquet(f)
        dfs.append(df)
    combined = pd.concat(dfs, ignore_index=True)
    print(f"Loaded {len(combined):,} rows from {len(all_files)} tickers")
    return combined


def run_data_quality_checks(bronze_dir: str = "./data/bronze"):
    """Run all data quality checks and print results."""

    print("\n" + "="*60)
    print("SP500 PIPELINE - DATA QUALITY REPORT")
    print(f"Run time: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("="*60 + "\n")

    df = load_all_stocks(bronze_dir)

    context = gx.get_context(mode="ephemeral")
    data_source = context.data_sources.add_pandas("stocks_datasource")
    data_asset = data_source.add_dataframe_asset("stocks")
    batch_definition = data_asset.add_batch_definition_whole_dataframe("full_batch")
    batch = batch_definition.get_batch(batch_parameters={"dataframe": df})

    suite = context.suites.add(
        gx.ExpectationSuite(name="sp500_quality_suite")
    )

    # 1. Required columns exist
    suite.add_expectation(gx.expectations.ExpectTableColumnsToMatchSet(
        column_set=["ticker", "date", "open", "high", "low", "close", "volume"],
        exact_match=False
    ))

    # 2. No nulls in key columns
    for col in ["ticker", "date", "close", "volume"]:
        suite.add_expectation(gx.expectations.ExpectColumnValuesToNotBeNull(
            column=col
        ))

    # 3. High >= Low always
    suite.add_expectation(gx.expectations.ExpectColumnPairValuesAToBeGreaterThanB(
        column_A="high", column_B="low", or_equal=True
    ))

    # 4. Expected number of tickers
    suite.add_expectation(gx.expectations.ExpectColumnUniqueValueCountToBeBetween(
        column="ticker", min_value=500, max_value=510
    ))

    # 5. Total row count
    suite.add_expectation(gx.expectations.ExpectTableRowCountToBeBetween(
        min_value=500000, max_value=2000000
    ))

    validation_definition = context.validation_definitions.add(
        gx.ValidationDefinition(
            name="sp500_validation",
            data=batch_definition,
            suite=suite
        )
    )

    results = validation_definition.run(
        batch_parameters={"dataframe": df}
    )

    print("\n DATA QUALITY RESULTS")
    print("-" * 60)

    passed = 0
    failed = 0

    for result in results.results:
        status = "PASS" if result.success else "FAIL"
        expectation_type = result.expectation_config.type
        if result.success:
            passed += 1
        else:
            failed += 1
        print(f"{status} - {expectation_type}")
        if not result.success:
            print(f"         Details: {result.result}")

    print("-" * 60)
    print(f"\nPassed : {passed}")
    print(f"Failed : {failed}")
    print(f"Score  : {passed/(passed+failed)*100:.1f}%")
    print("\n" + "="*60)

    return passed, failed


if __name__ == "__main__":
    run_data_quality_checks("./data/bronze")