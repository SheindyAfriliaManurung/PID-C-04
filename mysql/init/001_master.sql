CREATE TABLE IF NOT EXISTS location_master (
    location_id VARCHAR(40) PRIMARY KEY,
    location_type VARCHAR(40) NOT NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE
);

INSERT INTO location_master (location_id, location_type)
VALUES
    ('ICU-A', 'critical_care'),
    ('ICU-B', 'critical_care'),
    ('ICU-C', 'critical_care'),
    ('ICU-D', 'critical_care'),
    ('OR-1', 'operating_room'),
    ('OR-2', 'operating_room'),
    ('OR-3', 'operating_room'),
    ('OR-4', 'operating_room'),
    ('PHARMACY-F1', 'pharmacy'),
    ('PHARMACY-F2', 'pharmacy'),
    ('PHARMACY-F3', 'pharmacy'),
    ('PHARMACY-F4', 'pharmacy'),
    ('VACCINE-F1', 'vaccine_storage'),
    ('VACCINE-F2', 'vaccine_storage'),
    ('VACCINE-F3', 'vaccine_storage'),
    ('VACCINE-F4', 'vaccine_storage'),
    ('POWER-PANEL-1', 'electrical'),
    ('POWER-PANEL-2', 'electrical'),
    ('POWER-PANEL-3', 'electrical'),
    ('POWER-PANEL-4', 'electrical')
ON DUPLICATE KEY UPDATE
    location_type = VALUES(location_type),
    active = TRUE;

CREATE TABLE IF NOT EXISTS device_master (
    device_id VARCHAR(40) PRIMARY KEY,
    device_type VARCHAR(40) NOT NULL,
    location_id VARCHAR(40) NOT NULL,
    plausibility_min_temp_c DECIMAL(6,2) NULL,
    plausibility_max_temp_c DECIMAL(6,2) NULL,
    active BOOLEAN NOT NULL DEFAULT TRUE,
    CONSTRAINT fk_device_master_location
        FOREIGN KEY (location_id) REFERENCES location_master(location_id)
);

INSERT INTO device_master
    (device_id, device_type, location_id, plausibility_min_temp_c, plausibility_max_temp_c)
VALUES
    ('ROOM-001', 'room', 'ICU-A', 0, 50),
    ('ROOM-002', 'room', 'ICU-B', 0, 50),
    ('ROOM-003', 'room', 'ICU-C', 0, 50),
    ('ROOM-004', 'room', 'ICU-D', 0, 50),
    ('ROOM-005', 'room', 'OR-1', 0, 50),
    ('ROOM-006', 'room', 'OR-2', 0, 50),
    ('ROOM-007', 'room', 'OR-3', 0, 50),
    ('ROOM-008', 'room', 'OR-4', 0, 50),
    ('FRIDGE-001', 'medicine_fridge', 'PHARMACY-F1', -20, 20),
    ('FRIDGE-002', 'medicine_fridge', 'PHARMACY-F2', -20, 20),
    ('FRIDGE-003', 'medicine_fridge', 'PHARMACY-F3', -20, 20),
    ('FRIDGE-004', 'medicine_fridge', 'PHARMACY-F4', -20, 20),
    ('FRIDGE-005', 'medicine_fridge', 'VACCINE-F1', -20, 20),
    ('FRIDGE-006', 'medicine_fridge', 'VACCINE-F2', -20, 20),
    ('FRIDGE-007', 'medicine_fridge', 'VACCINE-F3', -20, 20),
    ('FRIDGE-008', 'medicine_fridge', 'VACCINE-F4', -20, 20),
    ('UPS-001', 'ups', 'POWER-PANEL-1', NULL, NULL),
    ('UPS-002', 'ups', 'POWER-PANEL-2', NULL, NULL),
    ('UPS-003', 'ups', 'POWER-PANEL-3', NULL, NULL),
    ('UPS-004', 'ups', 'POWER-PANEL-4', NULL, NULL)
ON DUPLICATE KEY UPDATE
    device_type = VALUES(device_type),
    location_id = VALUES(location_id),
    plausibility_min_temp_c = VALUES(plausibility_min_temp_c),
    plausibility_max_temp_c = VALUES(plausibility_max_temp_c),
    active = TRUE;

CREATE TABLE IF NOT EXISTS operating_threshold (
    threshold_name VARCHAR(50) PRIMARY KEY,
    threshold_value DECIMAL(10,2) NOT NULL,
    unit VARCHAR(20) NOT NULL
);

INSERT INTO operating_threshold (threshold_name, threshold_value, unit)
VALUES
    ('cold_chain_min_temp_c', 2, 'celsius'),
    ('cold_chain_max_temp_c', 8, 'celsius'),
    ('cold_chain_warning_minutes', 5, 'minutes'),
    ('cold_chain_critical_minutes', 30, 'minutes'),
    ('max_observation_gap_minutes', 5, 'minutes'),
    ('ups_max_load_pct', 80, 'percent')
ON DUPLICATE KEY UPDATE threshold_value = VALUES(threshold_value);
