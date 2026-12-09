# Smart Sensor Data Processing System
## Producer–Consumer Problem using Python

### Requirements
- Python 3.9+
- Streamlit
- Pandas

### Setup (Windows / VS Code)
1. Extract the project ZIP.
2. Open the extracted folder in VS Code.
3. Open Terminal.
4. Create and activate a virtual environment (optional but recommended):

   ```bash
   python -m venv venv
   venv\Scripts\activate
   ```

5. Install dependencies:

   ```bash
   pip install -r requirements.txt
   ```

6. Run the application:

   ```bash
   streamlit run app.py
   ```

7. Open the local URL shown in the terminal (usually http://localhost:8501).

### How to demonstrate
1. Set buffer capacity to 5 or 10.
2. Set 4 producers and 2 consumers.
3. Choose Fast producer and Slow consumer. Observe buffer occupancy and producer waits.
4. Stop, then restart with Slow producer and Fast consumer. Observe consumer waits.
5. Increase consumer count and compare throughput.
6. Download the processed CSV.

### OS concepts
- Producers and consumers are Python threads.
- A fixed-size circular array is the bounded buffer.
- `empty` semaphore counts free slots.
- `full` semaphore counts occupied slots.
- `threading.Lock` acts as the mutex protecting the critical section.
- Semaphore acquire operations block when the required resource is unavailable.

### Important implementation note
This is a software simulation of sensors; no physical sensors are required.
The dashboard and generated readings are for academic demonstration, not real-world safety monitoring.
