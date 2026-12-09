import streamlit as st
import threading
import time
import random
import csv
import io
from collections import deque
from datetime import datetime

# =========================================================
# PAGE CONFIGURATION
# =========================================================
st.set_page_config(
    page_title="SensorFlow Operations Console",
    page_icon="📡",
    layout="wide"
)

# =========================================================
# MAROON THEME
# =========================================================
st.markdown("""
<style>
.stApp {
    background: #faf7f4;
    color: #30272a;
}
[data-testid="stSidebar"] {
    background: #f0e6e5;
}
h1, h2, h3 {
    color: #542632 !important;
}
.hero {
    background: #542632;
    color: white;
    padding: 30px;
    border-radius: 15px;
    border-left: 7px solid #b77b83;
    margin-bottom: 22px;
}
.hero h1 {
    color: white !important;
    margin: 10px 0;
}
.hero p {
    color: #f4e8e8;
    font-size: 16px;
}
.eyebrow {
    color: #e8bdc4;
    letter-spacing: 2px;
    font-size: 12px;
    font-weight: bold;
}
.panel {
    background: white;
    border: 1px solid #eadcdd;
    border-radius: 10px;
    padding: 15px;
    margin: 8px 0;
}
.value {
    color: #713344;
    font-size: 27px;
    font-weight: bold;
}
.small {
    color: #75666a;
    font-size: 13px;
}
div.stButton > button {
    background: #713344;
    color: white;
    border: none;
    border-radius: 8px;
    min-height: 42px;
    font-weight: 600;
}
div.stButton > button:hover {
    background: #8b4356;
    color: white;
}
</style>
""", unsafe_allow_html=True)


# =========================================================
# PRODUCER-CONSUMER SYSTEM
# =========================================================
class SensorSystem:

    def __init__(
        self,
        capacity,
        producer_count,
        consumer_count,
        producer_speed,
        consumer_speed
    ):
        self.capacity = capacity
        self.producer_count = producer_count
        self.consumer_count = consumer_count
        self.producer_speed = producer_speed
        self.consumer_speed = consumer_speed

        # Bounded buffer and synchronization
        self.buffer = deque()
        self.mutex = threading.Lock()
        self.empty = threading.Semaphore(capacity)
        self.full = threading.Semaphore(0)

        self.stop_event = threading.Event()
        self.threads = []

        # Statistics
        self.stats_lock = threading.Lock()
        self.produced = 0
        self.consumed = 0
        self.producer_waits = 0
        self.consumer_waits = 0
        self.total_queue_delay = 0.0
        self.total_processing_time = 0.0
        self.start_time = None

        # Recent activity and sensor readings
        self.events = deque(maxlen=25)
        self.history = deque(maxlen=500)

        self.sensor_values = {
            "Temperature": deque(maxlen=10),
            "Humidity": deque(maxlen=10),
            "Gas": deque(maxlen=10),
            "Motion": deque(maxlen=10)
        }

        self.sensor_ranges = {
            "Temperature": (20, 40, "°C"),
            "Humidity": (30, 90, "%"),
            "Gas": (100, 900, "ppm"),
            "Motion": (0, 1, "activity")
        }

    def log(self, message):
        with self.stats_lock:
            self.events.appendleft(
                datetime.now().strftime("%H:%M:%S") + " | " + message
            )

    def generate_data(self):
        sensor = random.choice(list(self.sensor_ranges.keys()))
        low, high, unit = self.sensor_ranges[sensor]
        value = round(random.uniform(low, high), 2)

        return {
            "sensor": sensor,
            "value": value,
            "unit": unit,
            "created": time.time(),
            "timestamp": datetime.now().strftime("%Y-%m-%d %H:%M:%S")
        }

    # -----------------------------------------------------
    # PRODUCER THREAD
    # -----------------------------------------------------
    def producer(self, producer_id):

        while not self.stop_event.is_set():

            item = self.generate_data()

            # Wait until an empty slot is available
            if not self.empty.acquire(timeout=0.2):
                with self.stats_lock:
                    self.producer_waits += 1
                continue

            if self.stop_event.is_set():
                self.empty.release()
                break

            # Critical section
            with self.mutex:
                self.buffer.append(item)

            self.full.release()

            with self.stats_lock:
                self.produced += 1
                self.sensor_values[item["sensor"]].append(item["value"])

                self.history.append({
                    "time": item["timestamp"],
                    "sensor": item["sensor"],
                    "value": item["value"],
                    "unit": item["unit"],
                    "status": "Produced"
                })

            self.log(
                "Producer " + str(producer_id) +
                " generated " + item["sensor"] +
                ": " + str(item["value"]) + " " + item["unit"]
            )

            time.sleep(self.producer_speed)

    # -----------------------------------------------------
    # CONSUMER THREAD
    # -----------------------------------------------------
    def consumer(self, consumer_id):

        while True:

            # Wait until an item is available
            if not self.full.acquire(timeout=0.2):
                with self.stats_lock:
                    self.consumer_waits += 1

                if self.stop_event.is_set():
                    break
                continue

            # Critical section
            with self.mutex:
                if self.buffer:
                    item = self.buffer.popleft()
                else:
                    item = None

            if item is None:
                self.empty.release()
                if self.stop_event.is_set():
                    break
                continue

            self.empty.release()

            queue_delay = time.time() - item["created"]
            processing_start = time.time()

            time.sleep(self.consumer_speed)

            processing_time = time.time() - processing_start

            with self.stats_lock:
                self.consumed += 1
                self.total_queue_delay += queue_delay
                self.total_processing_time += processing_time

                self.history.append({
                    "time": datetime.now().strftime("%Y-%m-%d %H:%M:%S"),
                    "sensor": item["sensor"],
                    "value": item["value"],
                    "unit": item["unit"],
                    "status": "Consumed"
                })

            self.log(
                "Consumer " + str(consumer_id) +
                " processed " + item["sensor"] +
                ": " + str(item["value"]) + " " + item["unit"]
            )

            # After stopping, finish remaining buffered items
            if self.stop_event.is_set():
                with self.mutex:
                    if not self.buffer:
                        break

    # -----------------------------------------------------
    # START AND STOP
    # -----------------------------------------------------
    def start(self):
        self.start_time = time.time()
        self.stop_event.clear()
        self.threads = []

        for i in range(self.producer_count):
            t = threading.Thread(
                target=self.producer,
                args=(i + 1,),
                daemon=True
            )
            self.threads.append(t)
            t.start()

        for i in range(self.consumer_count):
            t = threading.Thread(
                target=self.consumer,
                args=(i + 1,),
                daemon=True
            )
            self.threads.append(t)
            t.start()

        self.log("Simulation started")

    def stop(self):
        self.stop_event.set()

        for t in self.threads:
            t.join(timeout=2)

        self.log("Simulation stopped")

    # -----------------------------------------------------
    # METRICS
    # -----------------------------------------------------
    def get_metrics(self):

        with self.stats_lock:
            elapsed = (
                max(time.time() - self.start_time, 0.001)
                if self.start_time else 0.001
            )

            avg_queue = (
                self.total_queue_delay / self.consumed
                if self.consumed else 0
            )

            avg_processing = (
                self.total_processing_time / self.consumed
                if self.consumed else 0
            )

            return {
                "produced": self.produced,
                "consumed": self.consumed,
                "producer_waits": self.producer_waits,
                "consumer_waits": self.consumer_waits,
                "queue_delay": avg_queue,
                "processing_time": avg_processing,
                "throughput": self.consumed / elapsed,
                "elapsed": elapsed,
                "events": list(self.events),
                "history": list(self.history),
                "sensor_values": {
                    name: list(values)
                    for name, values in self.sensor_values.items()
                }
            }

    def get_buffer_size(self):
        with self.mutex:
            return len(self.buffer)


# =========================================================
# SESSION STATE
# =========================================================
if "system" not in st.session_state:
    st.session_state.system = None

if "running" not in st.session_state:
    st.session_state.running = False


# =========================================================
# SIDEBAR SETTINGS
# =========================================================
st.sidebar.title("Simulation Settings")
st.sidebar.caption("Configure your system before starting.")

capacity = st.sidebar.slider(
    "Buffer Capacity", 5, 30, 10
)

producer_count = st.sidebar.slider(
    "Number of Producers", 1, 6, 2
)

consumer_count = st.sidebar.slider(
    "Number of Consumers", 1, 6, 2
)

producer_choice = st.sidebar.selectbox(
    "Sensor Generation Speed",
    ["Slow", "Normal", "Fast"],
    index=1
)

consumer_choice = st.sidebar.selectbox(
    "Server Processing Speed",
    ["Slow", "Normal", "Fast"],
    index=1
)

speed_values = {
    "Slow": 1.5,
    "Normal": 0.7,
    "Fast": 0.2
}

producer_speed = speed_values[producer_choice]
consumer_speed = speed_values[consumer_choice]

start_button = st.sidebar.button(
    "▶ Start Simulation",
    disabled=st.session_state.running,
    use_container_width=True
)

stop_button = st.sidebar.button(
    "■ Stop Simulation",
    disabled=not st.session_state.running,
    use_container_width=True
)

if start_button:
    system = SensorSystem(
        capacity,
        producer_count,
        consumer_count,
        producer_speed,
        consumer_speed
    )

    st.session_state.system = system
    st.session_state.running = True
    system.start()
    st.rerun()

if stop_button and st.session_state.system:
    st.session_state.system.stop()
    st.session_state.running = False
    st.rerun()


# =========================================================
# MAIN HEADER
# =========================================================
st.markdown("""
<div class="hero">
    <div class="eyebrow">OPERATING SYSTEMS · MINI PROJECT</div>
    <h1>SensorFlow Operations Console</h1>
    <p>
        Multi-sensor data processing and monitoring<br>
        using Producer–Consumer synchronization
    </p>
</div>
""", unsafe_allow_html=True)


# =========================================================
# INTRODUCTION SCREEN
# =========================================================
if st.session_state.system is None:

    st.info(
        "Configure the simulation in the sidebar "
        "and click Start Simulation."
    )

    st.subheader("System Features")

    st.markdown("""
    - Multiple sensor producer threads
    - Multiple server consumer threads
    - Bounded buffer for temporary data storage
    - Mutex lock for critical-section protection
    - Empty and Full semaphores for synchronization
    - Live system statistics
    - Sensor activity history
    - CSV data export
    """)

    st.subheader("Operating System Concepts")

    st.markdown("""
    **Producer:** Generates sensor readings.

    **Consumer:** Processes readings from the shared buffer.

    **Mutex:** Allows only one thread at a time to access
    the buffer's critical section.

    **Empty semaphore:** Tracks available buffer slots.

    **Full semaphore:** Tracks occupied buffer slots.
    """)

    st.stop()


# =========================================================
# LIVE DASHBOARD
# =========================================================
@st.fragment(run_every=1)
def live_dashboard():

    system = st.session_state.system

    if system is None:
        return

    metrics = system.get_metrics()
    buffer_size = system.get_buffer_size()

    st.subheader("Live System Overview")

    if st.session_state.running:
        st.success("Simulation Running")
    else:
        st.warning("Simulation Stopped")

    # Main metrics
    c1, c2, c3, c4 = st.columns(4)

    c1.metric("Produced Records", metrics["produced"])
    c2.metric("Consumed Records", metrics["consumed"])
    c3.metric(
        "Buffer Occupancy",
        str(buffer_size) + " / " + str(system.capacity)
    )
    c4.metric(
        "Throughput",
        f"{metrics['throughput']:.2f} records/sec"
    )

    st.divider()

    # Buffer monitor
    st.subheader("Bounded Buffer Monitor")

    st.progress(
        min(buffer_size / system.capacity, 1.0)
    )

    st.caption(
        f"Occupied slots: {buffer_size} | "
        f"Available slots: {system.capacity - buffer_size} | "
        f"Capacity: {system.capacity}"
    )

    st.divider()

    # Synchronization statistics
    st.subheader("Synchronization Statistics")

    a, b = st.columns(2)

    a.metric(
        "Producer Wait Timeouts",
        metrics["producer_waits"]
    )

    b.metric(
        "Consumer Wait Timeouts",
        metrics["consumer_waits"]
    )

    a, b = st.columns(2)

    a.metric(
        "Average Queue Delay",
        f"{metrics['queue_delay']:.3f} sec"
    )

    b.metric(
        "Average Processing Time",
        f"{metrics['processing_time']:.3f} sec"
    )

    st.caption(
        "Wait timeout counts represent unsuccessful 0.2-second "
        "semaphore acquire attempts, not unique waiting episodes."
    )

    st.divider()

    # Sensor readings without charts or dataframes
    st.subheader("Sensor Monitoring")

    sensor_columns = st.columns(4)

    for column, (sensor, values) in zip(
        sensor_columns,
        metrics["sensor_values"].items()
    ):
        with column:
            latest = values[-1] if values else None
            unit = system.sensor_ranges[sensor][2]

            if latest is None:
                st.metric(sensor, "No data")
            else:
                st.metric(sensor, f"{latest} {unit}")

            if values:
                st.caption(
                    "Recent: " +
                    ", ".join(str(v) for v in values[-5:])
                )

    st.divider()

    # Recent activity
    st.subheader("Recent System Activity")

    if metrics["events"]:
        for event in metrics["events"][:12]:
            st.markdown("- " + event)
    else:
        st.caption("Waiting for sensor activity...")

    st.divider()

    # CSV download
    st.subheader("Data Export")

    output = io.StringIO()
    writer = csv.writer(output)

    writer.writerow([
        "Time", "Sensor", "Value", "Unit", "Status"
    ])

    for record in metrics["history"]:
        writer.writerow([
            record["time"],
            record["sensor"],
            record["value"],
            record["unit"],
            record["status"]
        ])

    st.download_button(
        "⬇ Download Sensor Data CSV",
        data=output.getvalue(),
        file_name="sensor_data.csv",
        mime="text/csv",
        use_container_width=True
    )


live_dashboard()

# =========================================================
# FOOTER
# =========================================================
st.divider()

st.caption(
    "SensorFlow Operations Console | "
    "Operating Systems Mini Project | "
    "Python Threads, Mutex and Semaphores"
)
