-- DataFlowX Database Initialization (Student Version)
-- This creates a simple database for storing our sensor data

-- Create the dataflowx database
CREATE DATABASE dataflowx;

-- Connect to it
\c dataflowx;

-- Create a simple table for sensor readings
-- This is where our validated data will be stored
CREATE TABLE IF NOT EXISTS sensor_readings (
    id SERIAL PRIMARY KEY,
    sensor_id VARCHAR(50) NOT NULL,
    temperature FLOAT,
    humidity FLOAT,
    timestamp TIMESTAMP NOT NULL,
    loaded_at TIMESTAMP DEFAULT CURRENT_TIMESTAMP,
    CONSTRAINT valid_temperature CHECK (temperature BETWEEN -40 AND 85),
    CONSTRAINT valid_humidity CHECK (humidity BETWEEN 0 AND 100)
);

-- Create an index to make queries faster
CREATE INDEX idx_sensor_id ON sensor_readings(sensor_id);
CREATE INDEX idx_timestamp ON sensor_readings(timestamp);

-- Grant permissions to the dataflowx user
CREATE USER dataflowx WITH PASSWORD 'dataflowx123';
GRANT ALL PRIVILEGES ON DATABASE dataflowx TO dataflowx;
GRANT ALL PRIVILEGES ON ALL TABLES IN SCHEMA public TO dataflowx;
GRANT ALL PRIVILEGES ON ALL SEQUENCES IN SCHEMA public TO dataflowx;

-- Done! The database is ready to use
