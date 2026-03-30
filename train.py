import sys
import time

print("training start")
for i in range(5):
    print(f"step={i}")
    time.sleep(0.2)

print("warn: sample stderr", file=sys.stderr)
print("training done")
