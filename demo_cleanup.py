#!/usr/bin/env python3
"""
Demonstration of graceful cleanup in test_runner
This script shows that processes are properly cleaned up on exit
"""

import subprocess
import time
import os
import signal

def check_running_nodes():
    """Check how many node processes are running."""
    result = subprocess.run(
        ["pgrep", "-f", "python3 server/node_server.py"],
        capture_output=True,
        text=True
    )
    if result.returncode == 0:
        pids = result.stdout.strip().split('\n')
        return pids
    return []

def main():
    print("=" * 70)
    print("Demonstration: Test Runner Graceful Cleanup")
    print("=" * 70)

    # 1. Clean slate
    print("\n1. Ensuring clean slate...")
    subprocess.run(["pkill", "-f", "python3 server/node_server.py"],
                   stderr=subprocess.DEVNULL)
    subprocess.run(["pkill", "-f", "python3 test_runner.py"],
                   stderr=subprocess.DEVNULL)
    time.sleep(2)

    initial_pids = check_running_nodes()
    print(f"   Initial running nodes: {len(initial_pids)}")

    # 2. Start test runner in background
    print("\n2. Starting test_runner.py (will auto-answer prompts)...")

    # Create a minimal test CSV
    test_csv = "/tmp/demo_test.csv"
    with open(test_csv, 'w') as f:
        f.write('Set Number,Transactions,Live Nodes\n')
        f.write('1,"(1001, 1002, 1)","[n1, n2, n3]"\n')

    # Start test runner (it will wait for input)
    test_runner_process = subprocess.Popen(
        ["python3", "test_runner.py", test_csv],
        stdin=subprocess.PIPE,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
        cwd=os.path.dirname(os.path.abspath(__file__))
    )

    print(f"   Test runner started (PID: {test_runner_process.pid})")

    # Give it time to load and prompt
    time.sleep(3)

    # Answer 'yes' to first prompt to trigger node startup
    print("\n3. Answering 'yes' to start first test set...")
    try:
        test_runner_process.stdin.write('y\n')
        test_runner_process.stdin.flush()
    except:
        pass

    # Wait for nodes to start
    print("   Waiting for nodes to start...")
    time.sleep(8)

    # 3. Check nodes are running
    print("\n4. Checking running node processes...")
    running_pids = check_running_nodes()
    print(f"   Running nodes: {len(running_pids)}")
    for pid in running_pids:
        print(f"     - PID {pid}")

    # 4. Send interrupt signal to test runner
    print("\n5. Sending SIGINT to test_runner (simulating Ctrl+C)...")
    test_runner_process.send_signal(signal.SIGINT)

    # Wait for cleanup
    print("   Waiting for cleanup to complete...")
    time.sleep(3)

    # 5. Verify cleanup
    print("\n6. Verifying all processes were cleaned up...")
    final_pids = check_running_nodes()
    print(f"   Running nodes after cleanup: {len(final_pids)}")

    if len(final_pids) == 0:
        print("   ✓ SUCCESS: All node processes were terminated!")
    else:
        print(f"   ✗ FAILURE: {len(final_pids)} node processes still running:")
        for pid in final_pids:
            print(f"     - PID {pid}")

    # 6. Check log files
    print("\n7. Checking log files...")
    log_file = "/tmp/node_8001.log"
    if os.path.exists(log_file):
        size_before = os.path.getsize(log_file)
        print(f"   Log size: {size_before} bytes")
        time.sleep(2)
        size_after = os.path.getsize(log_file)

        if size_after == size_before:
            print("   ✓ Log file stopped growing (process terminated)")
        else:
            print(f"   ✗ Log file grew by {size_after - size_before} bytes")

    print("\n" + "=" * 70)
    print("Demonstration Complete!")
    print("=" * 70)

    # Cleanup
    try:
        test_runner_process.kill()
        test_runner_process.wait()
    except:
        pass

if __name__ == "__main__":
    main()
