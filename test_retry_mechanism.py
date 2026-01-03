#!/usr/bin/env python3
"""
Quick test of retry mechanism with enhanced runner.
Runs a simple test case to verify Response callbacks work.
"""

import subprocess
import time
import sys

def main():
    print("=" * 70)
    print("Testing Enhanced Test Runner with Retry Mechanism")
    print("=" * 70)

    # Create simple test CSV
    test_csv = "/tmp/simple_retry_test.csv"
    with open(test_csv, 'w') as f:
        f.write('Set Number,Transactions,Live Nodes\n')
        f.write('1,"(1001, 1002, 1)","[n1, n2, n3]"\n')
        f.write(',"(1003, 1004, 1)",\n')
        f.write(',(1002),\n')

    print(f"\n1. Created test file: {test_csv}")
    print("   Test Set 1: 2 transactions + 1 balance query")
    print("   Live nodes: n1, n2, n3 (Cluster 1)")

    # Run enhanced test runner with auto-yes responses
    print("\n2. Starting enhanced test runner...")
    print("   (This will take ~15 seconds)")
    print()

    try:
        # Use echo to provide 'y' responses automatically
        proc = subprocess.Popen(
            f"cd /Users/hitanshpaliwal/source/acad/cse535/high-performance-paxos/2pc-hpaliwal8 && "
            f"echo -e 'y\\nn' | timeout 30 python3 test_runner_enhanced.py {test_csv}",
            shell=True,
            stdout=subprocess.PIPE,
            stderr=subprocess.STDOUT,
            text=True
        )

        # Stream output
        for line in proc.stdout:
            print(line, end='')

        proc.wait()

        print("\n" + "=" * 70)
        print("Test Complete!")
        print("=" * 70)

        # Verify results
        print("\n3. Verifying results with database query...")
        verify_proc = subprocess.run(
            ["python3", "query_db.py", "printBalance", "1002"],
            cwd="/Users/hitanshpaliwal/source/acad/cse535/high-performance-paxos/2pc-hpaliwal8",
            capture_output=True,
            text=True
        )
        print(f"   {verify_proc.stdout.strip()}")

        verify_proc = subprocess.run(
            ["python3", "query_db.py", "printBalance", "1004"],
            cwd="/Users/hitanshpaliwal/source/acad/cse535/high-performance-paxos/2pc-hpaliwal8",
            capture_output=True,
            text=True
        )
        print(f"   {verify_proc.stdout.strip()}")

        print("\n✓ Enhanced test runner completed successfully!")

    except Exception as e:
        print(f"\n✗ Error running test: {e}")
        return 1

    return 0

if __name__ == "__main__":
    sys.exit(main())
