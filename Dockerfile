# Use an official Python runtime as a parent image
FROM python:3.12-slim

# Set the working directory in the container
WORKDIR /app

# Copy the requirements file into the container
COPY requirements.txt .

# Install the needed packages + PostgreSQL drivers
RUN pip install --no-cache-dir -r requirements.txt
RUN pip install streamlit plotly apache-airflow asyncpg psycopg2-binary

# Copy the rest of the project code into the container
COPY . .

# Expose the Streamlit port
EXPOSE 8501

# The default command will run the Streamlit dashboard
CMD ["streamlit", "run", "dashboards/app.py", "--server.port=8501", "--server.address=0.0.0.0"]