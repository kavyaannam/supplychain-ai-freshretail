# Data contracts

## FreshRetailNet-50K

| Object in workspace.freshretail_v2 | Grain and role |
|---|---|
| silver_daily | One store, product and business date. Keeps arrays, source attributes and the latest accepted revision |
| silver_hourly | One store, product, date and hour. Pairs the two arrays at the same index |
| dim_store, dim_product | One entity and valid_from date per observed attribute change. valid_to is exclusive |
| dim_date | One date from the first to last fact with a YYYYMMDD key, calendar fields and Monday week start |
| gold_features | One daily key with prior history, forecasts, errors and a nullable spike indicator |
| gold_city_day | Split, date and city. Compute rates as a ratio of sums |
| run_log, revisions | One event per processing state and one digest per accepted incremental file |

See the [source and license](freshretail.md) and [revision contract](operations.md). Sales are normalized quantities. Shipment and return events are unavailable.
