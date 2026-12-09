# 📡 Smart Sensor Data Processing System

### Producer–Consumer Synchronization using Python

A Python-based simulation of a smart sensor data processing system that demonstrates how operating systems manage data generated at different rates and processed by multiple consumers.

---

## 📌 1. Problem Statement

Sensors produce data at varying rates, while the server processes data at a different rate. This project implements a Producer–Consumer synchronization solution to manage sensor data efficiently, avoiding buffer overflow and underflow while ensuring smooth data processing.

## 🎯 2. Project Objectives

- Simulate multiple sensor data producers.
- Manage sensor readings using a bounded buffer.
- Process data using multiple consumer threads.
- Prevent buffer overflow and underflow.
- Demonstrate synchronization using mutex locks and semaphores.
- Monitor system performance through a live dashboard.
- Export sensor activity data as a CSV file.

## ✨ 3. Features

- Multiple producer and consumer threads.
- Configurable bounded buffer capacity.
- Adjustable sensor generation speed.
- Adjustable server processing speed.
- Live buffer occupancy monitoring.
- Producer and consumer wait statistics.
- Temperature, humidity, gas and motion sensor simulation.
- Average queue delay and processing time.
- System throughput measurement.
- Recent system activity monitoring.
- CSV data export.

## 🛠️ 4. Technologies Used

| Technology | Purpose |
|---|---|
| Python | Core programming language |
| Streamlit | Interactive dashboard |
| Threading | Concurrent producer and consumer execution |
| Semaphore | Producer–Consumer synchronization |
| Lock (Mutex) | Critical-section protection |
| Deque | Bounded buffer implementation |
| CSV | Sensor data export |

## ⚙️ 5. Operating System Concepts

| Concept | Implementation |
|---|---|
| Producer | Generates sensor readings |
| Consumer | Processes sensor readings |
| Bounded Buffer | Temporarily stores generated data using `deque` |
| Mutex Lock | Protects shared buffer access |
| Empty Semaphore | Tracks available buffer slots |
| Full Semaphore | Tracks occupied buffer slots |
| Multithreading | Allows concurrent execution of producers and consumers |
| Critical Section | Buffer insertion and removal operations |

### Synchronization Logic

- Producers generate sensor readings and insert them into the bounded buffer.
- Consumers retrieve and process readings from the buffer.
- The `empty` semaphore ensures producers do not insert data when the buffer is full.
- The `full` semaphore ensures consumers do not retrieve data when the buffer is empty.
- The mutex lock ensures only one thread accesses the shared buffer at a time.

## 🖥️ 6. Application Dashboard

The Streamlit dashboard provides:

- Simulation configuration.
- Live produced and consumed record counts.
- Buffer occupancy and available slots.
- Throughput monitoring.
- Synchronization statistics.
- Sensor reading monitoring.
- Recent system activity.
- CSV download functionality.

## 🚀 7. Installation and Setup

### Requirements

- Python 3.9 or above
- Streamlit
- Dependencies listed in `requirements.txt`

### Setup (Windows / VS Code)

**Step 1: Clone the repository**

```bash
git clone https://github.com/udaykr1320/Smart-Sensor-Producer-Consumer-System.git
```

**Step 2: Open the project folder**

Open the extracted or cloned project folder in VS Code.

**Step 3: Open the terminal**

**Step 4: Create a virtual environment (recommended)**

```bash
python -m venv venv
```

Activate it in PowerShell:

```powershell
.\venv\Scripts\Activate.ps1
```

If PowerShell blocks script execution, run:

```powershell
Set-ExecutionPolicy -Scope Process -ExecutionPolicy Bypass
```

Then activate the environment again.

**Step 5: Install dependencies**

```bash
pip install -r requirements.txt
```

**Step 6: Run the application**

```bash
streamlit run app.py
```

**Step 7: Open the application**

Open the local URL displayed in the terminal, usually:

`http://localhost:8501`

## 🧪 8. How to Demonstrate the Project

### Experiment 1: Buffer Overflow Prevention

1. Set buffer capacity to 5 or 10.
2. Set 4 producers and 2 consumers.
3. Select Fast producer and Slow consumer.
4. Observe buffer occupancy increasing.
5. Observe producer wait timeouts when the buffer becomes full.

### Experiment 2: Buffer Underflow Prevention

1. Stop the current simulation.
2. Restart with Slow producer and Fast consumer.
3. Observe consumer wait timeouts when the buffer becomes empty.
4. Verify that consumers do not process unavailable data.

### Experiment 3: Performance Comparison

1. Increase the number of consumers.
2. Compare throughput and processing statistics.
3. Observe how different production and processing speeds affect system performance.

### Experiment 4: Data Export

1. Run the simulation.
2. Navigate to Data Export.
3. Click Download Sensor Data CSV.
4. Inspect the exported sensor activity records.

## 📊 9. Expected Outcome

The system demonstrates how synchronization mechanisms coordinate multiple producers and consumers while managing a shared bounded buffer.

It helps visualize how different production and consumption rates affect buffer occupancy, waiting behavior and system throughput.

**Note:** Sensor readings are simulated using Python. No physical sensors are connected.

## 🔮 10. Future Enhancements

- Integration with real IoT sensors.
- Database storage for sensor readings.
- Advanced data visualization.
- Cloud-based sensor monitoring.
- Alert generation for abnormal sensor readings.
- Real-time hardware integration using ESP32.

## 👥 11. Team Members

- **Uday KR**
- **Shreyas NS**

## 🎓 12. Project Information

- **Project Domain:** Operating Systems
- **Project Type:** Mini Project
- **Application:** Smart Sensor Data Processing System
- **Core Concept:** Producer–Consumer Synchronization

---

⭐ If you find this project useful, feel free to explore the repository!
