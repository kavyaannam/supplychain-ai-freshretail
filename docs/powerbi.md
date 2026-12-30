# Power BI build guide

Use Get Data → Snowflake, enter an approved server and warehouse, select SUPPLY_DEV.MART.GOLD and import as Weekly. In Power Query coerce all seven columns to whole numbers and disable automatic date inference for WEEK. Create references for product, week and agency with a unique key per row. For routes add an agency-route text key in Weekly and a distinct lookup. Use single-direction one-to-many relationships to Weekly. No region dimension until a validated mapping exists.

```dax
Demand = SUM(Weekly[DEMAND])
Sold = SUM(Weekly[SOLD])
Returned = SUM(Weekly[RETURNED])
Return Ratio = DIVIDE([Returned], [Sold])
```

Create each measure separately. Format ratio as percent. Place measures on cards above demand by week, returned units by product and a matrix of agency then route with sold, returned and ratio. Set a drill-through filter on product. Validate totals against the warehouse and compare weighted ratios. With fixture-equivalent data expect 442 demand, 470 sold, 28 returned and 5.96%. No PBIX or live connection was created.
