lines = open('engine.py', encoding='utf-8', errors='ignore').read().splitlines()
for i in range(1809, 1965):
    if i < len(lines):
        print(f"{i+1}: {lines[i]}")
