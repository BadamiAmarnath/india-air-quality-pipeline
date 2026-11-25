# Dashboard (Tableau Public)

Tableau Public cannot connect to Snowflake, so the dashboard reads CSV extracts of the marts.

```bash
python -m ingestion.export_marts      # writes dashboard/data/city_daily.csv and city_hour_of_day.csv
```

| File | Grain | Use it for |
|---|---|---|
| `data/city_daily.csv` | one row per city per day | rankings, AQI-category counts, rain/wind vs PM2.5, maps |
| `data/city_hour_of_day.csv` | one row per city, month and hour of day | the hour-of-day heatmap |

Both files already include city, region, month, season and weekday, so Tableau needs no joins.

## Build it (about an hour)

1. Install **Tableau Public** (free) from https://public.tableau.com and sign in.
2. **Connect → Text file →** `data/city_daily.csv`. Then **Data → New Data Source → Text file →**
   `data/city_hour_of_day.csv`.
3. Make these four sheets.

**1. City ranking by average PM2.5** (`city_daily`)
- Rows: `City Name`. Columns: `AVG(Avg Pm2 5 Ugm3)`. Sort descending.
- Filter `Date Day` → *Relative dates* → *Last 12 months*. Duplicate the sheet with
  *This month* for the "this month vs last 12 months" view.
- Add a reference line at **60** (India's 24-hour PM2.5 standard).

**2. When is the air worst? Hour-of-day heatmap** (`city_hour_of_day`)
- Columns: `Hour Of Day` (as a dimension, discrete). Rows: `City Name`.
- Mark type: *Square*. Color: `AVG(Avg Pm2 5 Ugm3)`, sequential palette (light → dark red).
- Filter: `Season` (show the filter; *Post-monsoon* and *Winter* tell the smog story).

**3. Days per AQI category per city** (`city_daily`)
- Rows: `City Name`. Columns: `CNT(Date Day)`. Color: `Cpcb Pm25 Category`.
- Sort the colour legend by `Cpcb Pm25 Category Rank`: Good, Satisfactory, Moderate, Poor,
  Very Poor, Severe. Use the CPCB colour order: dark green, light green, yellow, orange,
  red, maroon.
- Filter `Year Month` so you can show one month (e.g. November).

**4. Does rain or wind clean the air?** (`city_daily`)
- Scatter: Columns `Avg Wind Speed Kmh`, Rows `Avg Pm2 5 Ugm3`, Detail `City Name` + `Date Day`.
- Color: `Is Rainy Day`. **Analytics → Trend Line**.
- A second small bar chart helps: `Is Rainy Day` vs `AVG(Avg Pm2 5 Ugm3)`.

4. **Dashboard → New Dashboard**, drag the four sheets in, add `Region` and `Season` filters
   (*Apply to all worksheets using this data source*), a title, and a text box with the
   findings from the main README.
5. **File → Save to Tableau Public**. Copy the link into the main README and LinkedIn.
6. Save a screenshot here as `dashboard.png`.

## Refreshing

After new daily runs: `python -m ingestion.export_marts`, then in Tableau **Data → Refresh**
and save to Tableau Public again.
