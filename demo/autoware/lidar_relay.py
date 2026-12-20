"""Forward CARLA CDR bytes to a dedicated ROS sensor topic without re-encoding."""
import rclpy
from rclpy.node import Node
from rclpy.qos import QoSProfile, ReliabilityPolicy
from sensor_msgs.msg import PointCloud2


def main():
    rclpy.init()
    node = Node("pcla_lidar_relay")
    # The incoming sample can exceed Docker Desktop's entire UDP receive
    # buffer. Ask the reliable Zenoh writer to retransmit missing fragments.
    incoming = QoSProfile(depth=5, reliability=ReliabilityPolicy.RELIABLE)
    outgoing = QoSProfile(depth=1, reliability=ReliabilityPolicy.BEST_EFFORT)
    publisher = node.create_publisher(PointCloud2, "/pcla/lidar", outgoing)
    node.create_subscription(
        PointCloud2, "/sensing/lidar/top/pointcloud_raw_ex", publisher.publish, incoming, raw=True
    )
    try:
        rclpy.spin(node)
    finally:
        node.destroy_node()
        rclpy.try_shutdown()


if __name__ == "__main__":
    main()
