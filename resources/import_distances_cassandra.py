import json
import csv

input_file = "data/origin_dest_distances.jsonl"
output_file = "data/origin_dest_distances_cassandra.csv"

with open(input_file, "r") as fin, open(output_file, "w", newline="") as fout:
    writer = csv.writer(fout)
    writer.writerow(["origin", "dest", "distance"])

    for line in fin:
        row = json.loads(line)
        writer.writerow([
            row["Origin"],
            row["Dest"],
            int(row["Distance"])
        ])

print(f"CSV generado: {output_file}")
