#!/usr/bin/env python

import signal
import threading

import rclpy
from rclpy.executors import ExternalShutdownException
from rclpy.signals import SignalHandlerOptions

from ros_tcp_endpoint import TcpServer


def main(args=None):
    # An incoming Unity packet can still call a ROS publisher until the TCP
    # reader has joined. Defer ROS context shutdown until the transport stops.
    stop_event = threading.Event()

    def request_stop(signum, frame):
        stop_event.set()

    rclpy.init(args=args, signal_handler_options=SignalHandlerOptions.NO)
    previous_handlers = {
        sig: signal.signal(sig, request_stop) for sig in (signal.SIGINT, signal.SIGTERM)
    }
    try:
        tcp_server = TcpServer("UnityEndpoint")
        try:
            tcp_server.start()
            tcp_server.setup_executor(stop_event)
        except (KeyboardInterrupt, ExternalShutdownException):
            pass
        finally:
            tcp_server.stop()
            if tcp_server.executor is not None:
                tcp_server.executor.shutdown()
            tcp_server.destroy_nodes()
    finally:
        rclpy.try_shutdown()
        for sig, handler in previous_handlers.items():
            signal.signal(sig, handler)


if __name__ == "__main__":
    main()
