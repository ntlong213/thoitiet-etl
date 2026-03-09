CREATE TABLE IF NOT EXISTS weather (
    id SERIAL PRIMARY KEY,
    city VARCHAR(255),
    temperature FLOAT,
    humidity INTEGER,
    weather_description VARCHAR(255),
    date DATE
);    