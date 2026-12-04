-- Bronze Layer Validation
SELECT COUNT(*) FROM logistics.default.bronze_drivers;
SELECT COUNT(*) FROM logistics.default.bronze_vehicles;
SELECT COUNT(*) FROM logistics.default.bronze_routes;
SELECT COUNT(*) FROM logistics.default.bronze_deliveries;

-- Silver Layer Validation
SELECT COUNT(*) FROM logistics.default.silver_drivers;
SELECT COUNT(*) FROM logistics.default.silver_vehicles;
SELECT COUNT(*) FROM logistics.default.silver_routes;
SELECT COUNT(*) FROM logistics.default.silver_deliveries;

-- Gold Layer Validation
SELECT COUNT(*) FROM logistics.default.gold_delivery_performance;
SELECT COUNT(*) FROM logistics.default.gold_route_performance;
SELECT COUNT(*) FROM logistics.default.gold_driver_performance;
SELECT COUNT(*) FROM logistics.default.gold_vehicle_performance;
