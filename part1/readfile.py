#with open('Embedding Vector.txt', 'r', encoding='utf-8') as fp:
#    for i, line in enumerate(fp, start=1):
#        print(f"Dòng {i}: {line.strip()}") 


import json
embeddings = {}
with open ('Embedding Vector.txt', 'r', encoding = 'utf-8') as fp:
    lines = [line.strip() for line in fp if line.strip()]
    for i in range(0, len(lines), 2):
        name = lines[i]
        vector = json.loads(lines[i+1])
        embeddings[name] = vector

    for name, vector in embeddings.items():
        print(name, "-> So chieu: ", len(vector) )

