import json
import re
from pathlib import Path

root = Path(__file__).resolve().parent.parent

with open(root / "catalog/metadata.json", encoding="utf-8") as file:
    tables = set(json.load(file)["tables"])

programs = {
    "simulator/producer.py": "Simulation des capteurs",
    "streaming/consumer.py": "Traitement streaming",
    "streaming/batch_consumer.py": "Traitement par lots",
    "streaming/daily_batch.py": "Agrégation quotidienne"
}

kafka_variables = {
    "simulator/producer.py": (
        [], ["TOPIC"]
    ),
    "streaming/consumer.py": (
        ["TOPIC_IN"], ["TOPIC_OUT", "TOPIC_ANOMALIES"]
    ),
    "streaming/batch_consumer.py": (
        ["INPUT_TOPIC"], ["PROCESSED_TOPIC", "ANOMALIES_TOPIC"]
    )
}

lineage = []

for path, description in programs.items():

    code = (root / path).read_text(encoding="utf-8")

    reads = re.findall(
        r"\b(?:FROM|JOIN)\s+(?:public\.)?(\w+)",
        code, re.IGNORECASE
    )

    writes = re.findall(
        r"\bINSERT\s+INTO\s+(?:public\.)?(\w+)",
        code, re.IGNORECASE
    )

    topics = dict(re.findall(
        r"""(?m)^\s*(\w*TOPIC\w*)\s*=\s*["']([^"']+)["']""",
        code
    ))

    inputs, outputs = kafka_variables.get(path, ([], []))

    lineage.append({
        "program": path,
        "description": description,
        "reads": sorted(set(reads) & tables),
        "writes": sorted(set(writes) & tables),
        "kafka_inputs": [topics[name] for name in inputs],
        "kafka_outputs": [topics[name] for name in outputs]
    })

with open(root / "catalog/lineage.json", "w", encoding="utf-8") as file:
    json.dump(lineage, file, indent=4, ensure_ascii=False)

print(f"Lineage généré : {len(lineage)} transformations")