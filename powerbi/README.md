# Film ratings & reach

## Open the populated demo

Download [**TMDB.pbix**](demo/TMDB.pbix) with **Download raw file** and open it in Power BI Desktop for Windows. The file includes 110 synthetic rows and has no warehouse connection. Clear the filters to reproduce the example in the [project README](../README.md).

## Edit the project or connect PostgreSQL

A fresh checkout excludes the local Power BI cache. If the cards show **(Blank)** or Desktop reports incomplete tables, use **Refresh now** in the banner or **Home → Refresh** once. Save after the first successful import.

Open **TMDB.pbip** with a current Power BI Desktop for Windows. Keep the Report and SemanticModel folders next to the project. Enable Power BI project and enhanced report format (PBIR) support if your Desktop release lists them under Preview features.

1. Choose **Home → Refresh**. The default `UseDemo = true` loads 110 synthetic rows embedded in Power Query. The source card identifies demo mode. These figures are for testing interactions only.
2. Filter by **Year** and **Language** or select a chart mark to cross-filter the other visuals.
3. To load the warehouse, first build the dbt marts. Under **Transform data → Edit parameters**, set `ServerName` (default `localhost:5432`) and `DatabaseName` (default `tmdb_warehouse`), then set `UseDemo` to false. Apply and refresh. Supply read-only PostgreSQL credentials through Desktop and review the native SQL prompt.
4. Check the source card and totals before sharing. To distribute a single file, save a copy as PBIX in Desktop. Keep caches, credentials and imported warehouse data out of Git.

## Reading the report

Each row represents an active film with a known release year and at least one vote. The rating weights each film by its vote count. Charts group films by release year, not the date of the vote. The warehouse query appends the TMDB ID to distinguish identical titles.

## Warehouse query

```sql
select release_year::text as "Year", coalesce(original_language, 'unknown') as "Language",
       title || ' · ' || movie_id::text as "Film", vote_average::float8 as "Rating",
       vote_count::bigint as "VoteCount"
from gold_analytics.mart_movie_analytics
where release_year is not null and vote_count > 0 and vote_average is not null
```

## Rebuild the bundled sample

From the repository root, use an isolated Python 3.12 environment. The helper targets this single-page report and the literal demo rows in its Power Query expression. It never connects to the server.

```sh
python -m pip install pbix-mcp==0.9.154 pbixray==0.15.6
python powerbi/build_demo.py
python powerbi/check_demo.py
```

The check compares cached rows, DAX definitions and visual bindings. Open the result in Power BI Desktop to verify rendering. Only commit the generated synthetic sample. Save warehouse copies outside the repository.
