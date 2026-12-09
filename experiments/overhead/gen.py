
l = [10, 50, 100, 500, 1000]
for x in l:
    with open(f"{x}.yaml", "w") as f:
        f.write(f"range: {str(list(range(x)))}")