"""
Command line interface for NYC Taxi ETL pipeline.
"""

import sys
from pathlib import Path
from typing import Optional
import typer
from rich.console import Console
from rich.table import Table
from rich.progress import Progress, SpinnerColumn, TextColumn
from rich.panel import Panel

from .extract import DataExtractor
from .transform import DataTransformer
from .load import DataLoader
from .dq import DataQualityChecker
from .config import config
from .utils import setup_logging, ensure_directory, format_duration
from sqlalchemy import create_engine

# Initialize Typer app
app = typer.Typer(
    name="nyc-taxi-etl",
    help="NYC Taxi ETL Pipeline - Extract, Transform, and Load NYC taxi data",
    add_completion=False
)

# Initialize console for rich output
console = Console()

# Setup logging
logger = setup_logging(__name__)


@app.command()
def run(
    months: str = typer.Option(
        "2023-01..2023-03",
        "--months",
        "-m",
        help="Date range in format YYYY-MM..YYYY-MM or single month YYYY-MM"
    ),
    chunk_size: int = typer.Option(
        None,
        "--chunk-size",
        "-c",
        help="Chunk size for processing (default from config)"
    ),
    skip_staging: bool = typer.Option(
        False,
        "--skip-staging",
        help="Skip loading to staging table"
    ),
    temp_dir: Optional[str] = typer.Option(
        None,
        "--temp-dir",
        help="Temporary directory for downloads"
    ),
    verbose: bool = typer.Option(
        False,
        "--verbose",
        "-v",
        help="Enable verbose logging"
    )
):
    """Run the complete ETL pipeline."""
    
    if verbose:
        logger.setLevel("DEBUG")
    
    console.print(Panel.fit(
        "[bold blue]NYC Taxi ETL Pipeline[/bold blue]\n"
        f"Processing months: [bold green]{months}[/bold green]",
        title="🚕 ETL Pipeline"
    ))
    
    # Override chunk size if provided
    if chunk_size:
        config.etl['chunk_size'] = chunk_size
    
    # Initialize components
    engine = create_engine(config.get_database_url())
    extractor = DataExtractor(engine)
    transformer = DataTransformer(engine)
    loader = DataLoader(engine)
    
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        console=console
    ) as progress:
        
        # Extract phase
        task = progress.add_task("Extracting data...", total=None)
        try:
            dataframes = extractor.extract_date_range(months, temp_dir)
            progress.update(task, description="✅ Extraction complete")
        except Exception as e:
            progress.update(task, description="❌ Extraction failed")
            console.print(f"[red]Extraction error: {e}[/red]")
            raise typer.Exit(1)
        
        if not dataframes:
            console.print("[yellow]No new data to process[/yellow]")
            return
        
        total_rows = sum(len(df) for df in dataframes)
        console.print(f"[green]Extracted {total_rows:,} total rows[/green]")
        
        # Transform phase
        task = progress.add_task("Transforming data...", total=None)
        try:
            transformed_dfs = transformer.transform_dataframes(dataframes)
            progress.update(task, description="✅ Transformation complete")
        except Exception as e:
            progress.update(task, description="❌ Transformation failed")
            console.print(f"[red]Transformation error: {e}[/red]")
            raise typer.Exit(1)
        
        # Load phase
        task = progress.add_task("Loading data...", total=None)
        try:
            success = loader.load_dataframes(transformed_dfs, not skip_staging)
            if success:
                progress.update(task, description="✅ Loading complete")
            else:
                progress.update(task, description="❌ Loading failed")
                raise Exception("Loading failed")
        except Exception as e:
            progress.update(task, description="❌ Loading failed")
            console.print(f"[red]Loading error: {e}[/red]")
            raise typer.Exit(1)
    
    # Display summary
    console.print("\n[bold green]ETL Pipeline Complete! 🎉[/bold green]")
    
    # Get statistics
    extract_stats = extractor.get_extraction_stats()
    transform_stats = transformer.get_transformation_stats()
    load_stats = loader.get_loading_stats()
    
    # Create summary table
    table = Table(title="Pipeline Summary")
    table.add_column("Metric", style="cyan")
    table.add_column("Value", style="green")
    
    table.add_row("Files Processed", str(extract_stats['total_files']))
    table.add_row("Total Rows Extracted", f"{extract_stats['total_rows']:,}")
    table.add_row("Total Trips in Database", f"{transform_stats['total_trips']:,}")
    table.add_row("Average Fare", f"${transform_stats['avg_fare']:.2f}")
    table.add_row("Average Distance", f"{transform_stats['avg_distance']:.2f} miles")
    
    console.print(table)


@app.command()
def dq(
    check: Optional[str] = typer.Option(
        None,
        "--check",
        "-c",
        help="Specific check to run (basic, database, great_expectations, all)"
    ),
    output: Optional[str] = typer.Option(
        None,
        "--output",
        "-o",
        help="Output file for DQ report"
    ),
    verbose: bool = typer.Option(
        False,
        "--verbose",
        "-v",
        help="Enable verbose logging"
    )
):
    """Run data quality checks."""
    
    if verbose:
        logger.setLevel("DEBUG")
    
    console.print(Panel.fit(
        "[bold blue]Data Quality Checks[/bold blue]",
        title="🔍 Data Quality"
    ))
    
    # Initialize DQ checker
    engine = create_engine(config.get_database_url())
    dq_checker = DataQualityChecker(engine)
    
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        console=console
    ) as progress:
        
        task = progress.add_task("Running data quality checks...", total=None)
        
        try:
            # Run all checks
            results = dq_checker.run_all_checks()
            progress.update(task, description="✅ Data quality checks complete")
        except Exception as e:
            progress.update(task, description="❌ Data quality checks failed")
            console.print(f"[red]DQ check error: {e}[/red]")
            raise typer.Exit(1)
    
    # Display results
    passed_checks = sum(results.values())
    total_checks = len(results)
    
    console.print(f"\n[bold]Data Quality Results:[/bold] {passed_checks}/{total_checks} checks passed")
    
    # Create results table
    table = Table(title="Data Quality Check Results")
    table.add_column("Check", style="cyan")
    table.add_column("Status", style="green")
    
    for check_name, result in results.items():
        status = "✅ PASS" if result else "❌ FAIL"
        style = "green" if result else "red"
        table.add_row(check_name, f"[{style}]{status}[/{style}]")
    
    console.print(table)
    
    # Generate and save report if requested
    if output:
        report = dq_checker.generate_dq_report()
        ensure_directory(Path(output).parent)
        
        with open(output, 'w') as f:
            f.write(report)
        
        console.print(f"[green]DQ report saved to: {output}[/green]")
    
    # Exit with error code if any checks failed
    if not all(results.values()):
        console.print("[red]Some data quality checks failed![/red]")
        raise typer.Exit(1)


@app.command()
def report(
    output: str = typer.Option(
        "reports/summary.md",
        "--output",
        "-o",
        help="Output file for the report"
    ),
    verbose: bool = typer.Option(
        False,
        "--verbose",
        "-v",
        help="Enable verbose logging"
    )
):
    """Generate a comprehensive ETL report."""
    
    if verbose:
        logger.setLevel("DEBUG")
    
    console.print(Panel.fit(
        "[bold blue]Generating ETL Report[/bold blue]",
        title="📊 Report Generation"
    ))
    
    # Initialize components
    engine = create_engine(config.get_database_url())
    extractor = DataExtractor(engine)
    transformer = DataTransformer(engine)
    loader = DataLoader(engine)
    dq_checker = DataQualityChecker(engine)
    
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        console=console
    ) as progress:
        
        task = progress.add_task("Generating report...", total=None)
        
        try:
            # Gather statistics
            extract_stats = extractor.get_extraction_stats()
            transform_stats = transformer.get_transformation_stats()
            load_stats = loader.get_loading_stats()
            dq_report = dq_checker.generate_dq_report()
            
            progress.update(task, description="✅ Report generation complete")
        except Exception as e:
            progress.update(task, description="❌ Report generation failed")
            console.print(f"[red]Report generation error: {e}[/red]")
            raise typer.Exit(1)
    
    # Generate comprehensive report
    report_content = f"""# NYC Taxi ETL Pipeline Report

Generated: {pd.Timestamp.now().strftime('%Y-%m-%d %H:%M:%S')}

## Pipeline Overview

The NYC Taxi ETL pipeline processes yellow taxi trip data from the NYC Taxi & Limousine Commission.

## Extraction Statistics

- **Total Files Processed**: {extract_stats['total_files']:,}
- **Total Rows Extracted**: {extract_stats['total_rows']:,}
- **First Processed**: {extract_stats['first_processed'] or 'N/A'}
- **Last Processed**: {extract_stats['last_processed'] or 'N/A'}

## Transformation Statistics

- **Total Trips**: {transform_stats['total_trips']:,}
- **Average Trip Duration**: {format_duration(int(transform_stats['avg_duration']))}
- **Average Distance**: {transform_stats['avg_distance']:.2f} miles
- **Average Fare**: ${transform_stats['avg_fare']:.2f}
- **Earliest Trip**: {transform_stats['earliest_trip'] or 'N/A'}
- **Latest Trip**: {transform_stats['latest_trip'] or 'N/A'}

## Loading Statistics

- **Staging Table Rows**: {load_stats['staging_rows']:,}
- **Fact Table Rows**: {load_stats['fact_rows']:,}
- **Total Database Rows**: {load_stats['total_rows']:,}

## Data Quality Report

{dq_report}

## Configuration

- **Chunk Size**: {config.etl['chunk_size']:,}
- **Base URL**: {config.etl['base_url']}
- **Database**: {config.database['name']} on {config.database['host']}:{config.database['port']}

## Performance Notes

- Processing uses chunked reading to manage memory usage
- Bulk loading via PostgreSQL COPY for optimal performance
- Indexes created on key columns for query performance
- Data quality checks ensure data integrity

## Example Queries

### Top Pickup Hours
```sql
SELECT 
    EXTRACT(hour FROM pickup_datetime) as hour,
    COUNT(*) as trip_count,
    AVG(total_amount) as avg_fare
FROM dw.fact_trips 
GROUP BY hour 
ORDER BY trip_count DESC 
LIMIT 10;
```

### Average Fare by Zone
```sql
SELECT 
    z.zone_name,
    COUNT(*) as trip_count,
    AVG(f.total_amount) as avg_fare,
    AVG(f.trip_distance) as avg_distance
FROM dw.fact_trips f
JOIN dw.dim_zones z ON f.pickup_zone_id = z.zone_id
GROUP BY z.zone_id, z.zone_name
HAVING COUNT(*) > 100
ORDER BY avg_fare DESC
LIMIT 15;
```

### Revenue by Month
```sql
SELECT 
    DATE_TRUNC('month', pickup_datetime) as month,
    COUNT(*) as trips,
    SUM(total_amount) as revenue,
    AVG(total_amount) as avg_fare
FROM dw.fact_trips
GROUP BY month
ORDER BY month;
```
"""
    
    # Ensure output directory exists
    ensure_directory(Path(output).parent)
    
    # Write report
    with open(output, 'w') as f:
        f.write(report_content)
    
    console.print(f"[green]Report generated successfully: {output}[/green]")


@app.command()
def status():
    """Show current pipeline status."""
    
    console.print(Panel.fit(
        "[bold blue]Pipeline Status[/bold blue]",
        title="📈 Status Check"
    ))
    
    # Initialize components
    engine = create_engine(config.get_database_url())
    extractor = DataExtractor(engine)
    transformer = DataTransformer(engine)
    loader = DataLoader(engine)
    
    try:
        # Gather statistics
        extract_stats = extractor.get_extraction_stats()
        transform_stats = transformer.get_transformation_stats()
        load_stats = loader.get_loading_stats()
        
        # Create status table
        table = Table(title="Pipeline Status")
        table.add_column("Component", style="cyan")
        table.add_column("Status", style="green")
        table.add_column("Count", style="yellow")
        
        table.add_row("Files Processed", "✅ Active", str(extract_stats['total_files']))
        table.add_row("Rows Extracted", "✅ Active", f"{extract_stats['total_rows']:,}")
        table.add_row("Trips in Database", "✅ Active", f"{transform_stats['total_trips']:,}")
        table.add_row("Staging Table", "✅ Active", f"{load_stats['staging_rows']:,}")
        table.add_row("Fact Table", "✅ Active", f"{load_stats['fact_rows']:,}")
        
        console.print(table)
        
        # Show recent activity
        if extract_stats['last_processed']:
            console.print(f"\n[green]Last processed: {extract_stats['last_processed']}[/green]")
        else:
            console.print("\n[yellow]No data has been processed yet[/yellow]")
            
    except Exception as e:
        console.print(f"[red]Error checking status: {e}[/red]")
        raise typer.Exit(1)


@app.command()
def clean(
    staging: bool = typer.Option(
        False,
        "--staging",
        help="Clear staging table"
    ),
    all_data: bool = typer.Option(
        False,
        "--all",
        help="Clear all data (WARNING: destructive)"
    ),
    confirm: bool = typer.Option(
        False,
        "--confirm",
        help="Skip confirmation prompt"
    )
):
    """Clean up data from the pipeline."""
    
    if all_data and not confirm:
        if not typer.confirm("⚠️  This will delete ALL data. Are you sure?"):
            console.print("[yellow]Operation cancelled[/yellow]")
            return
    
    if staging and not confirm:
        if not typer.confirm("⚠️  This will clear the staging table. Continue?"):
            console.print("[yellow]Operation cancelled[/yellow]")
            return
    
    console.print(Panel.fit(
        "[bold blue]Data Cleanup[/bold blue]",
        title="🧹 Cleanup"
    ))
    
    # Initialize loader
    engine = create_engine(config.get_database_url())
    loader = DataLoader(engine)
    
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        console=console
    ) as progress:
        
        if staging:
            task = progress.add_task("Clearing staging table...", total=None)
            try:
                success = loader.clear_staging_table()
                if success:
                    progress.update(task, description="✅ Staging table cleared")
                else:
                    progress.update(task, description="❌ Failed to clear staging table")
                    raise Exception("Failed to clear staging table")
            except Exception as e:
                progress.update(task, description="❌ Staging cleanup failed")
                console.print(f"[red]Staging cleanup error: {e}[/red]")
                raise typer.Exit(1)
        
        if all_data:
            task = progress.add_task("Clearing all data...", total=None)
            try:
                # Clear staging
                loader.clear_staging_table()
                
                # Clear fact table
                with engine.connect() as conn:
                    conn.execute(text("DELETE FROM dw.fact_trips"))
                    conn.commit()
                
                progress.update(task, description="✅ All data cleared")
            except Exception as e:
                progress.update(task, description="❌ Data cleanup failed")
                console.print(f"[red]Data cleanup error: {e}[/red]")
                raise typer.Exit(1)
    
    console.print("[green]Cleanup completed successfully![/green]")


@app.command()
def optimize():
    """Optimize database performance."""
    
    console.print(Panel.fit(
        "[bold blue]Database Optimization[/bold blue]",
        title="⚡ Optimization"
    ))
    
    # Initialize loader
    engine = create_engine(config.get_database_url())
    loader = DataLoader(engine)
    
    with Progress(
        SpinnerColumn(),
        TextColumn("[progress.description]{task.description}"),
        console=console
    ) as progress:
        
        # Create indexes
        task = progress.add_task("Creating indexes...", total=None)
        try:
            success = loader.create_indexes()
            if success:
                progress.update(task, description="✅ Indexes created")
            else:
                progress.update(task, description="❌ Failed to create indexes")
                raise Exception("Failed to create indexes")
        except Exception as e:
            progress.update(task, description="❌ Index creation failed")
            console.print(f"[red]Index creation error: {e}[/red]")
            raise typer.Exit(1)
        
        # Vacuum tables
        task = progress.add_task("Vacuuming tables...", total=None)
        try:
            success = loader.vacuum_tables()
            if success:
                progress.update(task, description="✅ Tables vacuumed")
            else:
                progress.update(task, description="❌ Failed to vacuum tables")
                raise Exception("Failed to vacuum tables")
        except Exception as e:
            progress.update(task, description="❌ Vacuum failed")
            console.print(f"[red]Vacuum error: {e}[/red]")
            raise typer.Exit(1)
    
    console.print("[green]Database optimization completed![/green]")


if __name__ == "__main__":
    app()
