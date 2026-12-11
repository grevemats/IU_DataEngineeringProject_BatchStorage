# IU_DataEngineeringProject_BatchStorage
Data Engineering Project for IU: Batch Processing and data storage to MongoDB

## Technologies
- Python
- MongoDB
- Docker

## Dataset
OWID CO2 Dataset:
https://github.com/owid/co2-data

## Execution

Start the environment:

docker-compose up --build

The ingestion pipeline automatically downloads and stores the dataset in MongoDB.

## Database

Database: environmental_db

Collection: co2_emissions
