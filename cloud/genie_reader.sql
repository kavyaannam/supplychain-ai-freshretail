-- Administrator-reviewed template for a dedicated, existing reader group.
-- Run only in the intended workspace after group membership and inheritance review.
GRANT USE CATALOG ON CATALOG workspace TO `freshretail_genie_readers`;
GRANT USE SCHEMA ON SCHEMA workspace.freshretail_genie TO `freshretail_genie_readers`;
GRANT SELECT ON VIEW workspace.freshretail_genie.gold_city_day TO `freshretail_genie_readers`;
GRANT SELECT ON VIEW workspace.freshretail_genie.gold_features TO `freshretail_genie_readers`;
GRANT SELECT ON VIEW workspace.freshretail_genie.forecast_scorecard TO `freshretail_genie_readers`;
GRANT SELECT ON VIEW workspace.freshretail_genie.pipeline_health TO `freshretail_genie_readers`;
