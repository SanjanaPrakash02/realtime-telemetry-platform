import argparse
import json
import math
import random
import socket
import time
from dataclasses import asdict, dataclass


@dataclass
class TelemetryPacket:
    vehicle_id: str
    timestamp_ns: int
    seq_num: int
    # Attitude angles (degrees)
    theta: float  # Pitch
    phi: float    # Roll
    psi: float    # Yaw / Heading
    # Flight & subsystem metrics
    altitude_m: float
    airspeed_mps: float
    battery_voltage: float
    core_temp_c: float
    status: str


class VehicleSimulator:
    def __init__(self, vehicle_id: str, anomaly_rate: float = 0.02):
        self.vehicle_id = vehicle_id
        self.anomaly_rate = anomaly_rate
        self.seq_num = 0
        self.start_time = time.monotonic()
        self.battery_v = 28.0  # Nominal 28V avionics bus

    def next_packet(self) -> TelemetryPacket:
        t = time.monotonic() - self.start_time
        self.seq_num += 1

        # Smooth nominal flight profile
        theta = round(2.5 * math.sin(t * 0.4) + random.gauss(0, 0.15), 3)
        phi = round(12.0 * math.sin(t * 0.25) + random.gauss(0, 0.2), 3)
        psi = round((t * 3.0) % 360.0, 3)

        altitude_m = round(10500.0 + 120.0 * math.sin(t * 0.1) + random.gauss(0, 1.5), 2)
        airspeed_mps = round(235.0 + 5.0 * math.cos(t * 0.2) + random.gauss(0, 0.5), 2)

        # Slow battery discharge with floor
        self.battery_v = max(21.0, self.battery_v - 0.0005)
        battery_voltage = round(self.battery_v + random.gauss(0, 0.03), 3)
        core_temp_c = round(42.0 + 4.0 * math.sin(t * 0.05) + random.gauss(0, 0.2), 2)
        status = "NOMINAL"

        # Inject out-of-bounds readings to trigger downstream alerts
        if random.random() < self.anomaly_rate:
            fault_type = random.choice(["OVERHEAT", "LOW_VOLTAGE", "ATTITUDE_SPIKE"])
            status = f"ALERT_{fault_type}"
            if fault_type == "OVERHEAT":
                core_temp_c = round(random.uniform(88.0, 105.0), 2)
            elif fault_type == "LOW_VOLTAGE":
                battery_voltage = round(random.uniform(18.5, 20.5), 3)
            elif fault_type == "ATTITUDE_SPIKE":
                phi = round(random.choice([-1, 1]) * random.uniform(65.0, 85.0), 3)

        return TelemetryPacket(
            vehicle_id=self.vehicle_id,
            timestamp_ns=time.time_ns(),
            seq_num=self.seq_num,
            theta=theta,
            phi=phi,
            psi=psi,
            altitude_m=altitude_m,
            airspeed_mps=airspeed_mps,
            battery_voltage=battery_voltage,
            core_temp_c=core_temp_c,
            status=status,
        )


def run(host: str, port: int, rate_hz: float, vehicle_id: str, anomaly_rate: float) -> None:
    sock = socket.socket(socket.AF_INET, socket.SOCK_DGRAM)
    sim = VehicleSimulator(vehicle_id=vehicle_id, anomaly_rate=anomaly_rate)
    interval = 1.0 / rate_hz
    next_tick = time.perf_counter()

    print(f"[{vehicle_id}] Transmitting UDP telemetry to {host}:{port} at {rate_hz} Hz...")
    try:
        while True:
            packet = sim.next_packet()
            payload = json.dumps(asdict(packet)).encode("utf-8")
            sock.sendto(payload, (host, port))

            if packet.seq_num % int(max(1, rate_hz)) == 0 or packet.status != "NOMINAL":
                print(
                    f"seq={packet.seq_num:<6} status={packet.status:<18} "
                    f"alt={packet.altitude_m}m temp={packet.core_temp_c}C volt={packet.battery_voltage}V"
                )

            # Drift-compensated sleep to maintain accurate packet/sec rate
            next_tick += interval
            sleep_time = next_tick - time.perf_counter()
            if sleep_time > 0:
                time.sleep(sleep_time)
            else:
                next_tick = time.perf_counter()
    except KeyboardInterrupt:
        print(f"\nStopped after {sim.seq_num} packets.")
    finally:
        sock.close()


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description="UDP Aircraft/Satellite Telemetry Simulator")
    parser.add_argument("--host", default="127.0.0.1", help="Target ingest IP")
    parser.add_argument("--port", type=int, default=5005, help="Target ingest UDP port")
    parser.add_argument("--rate", type=float, default=20.0, help="Packets per second (Hz)")
    parser.add_argument("--id", default="SAT-01", help="Vehicle identifier")
    parser.add_argument("--anomaly-rate", type=float, default=0.02, help="Probability of fault packet (0.0 - 1.0)")
    args = parser.parse_args()

    run(args.host, args.port, args.rate, args.id, args.anomaly_rate)