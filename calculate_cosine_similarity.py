
import numpy as np
import math
import json


file_name = "Embedding Vector.txt"
def cosine_simularity(vecto_a, vecto_b):
    vecto_dot = np.dot(vecto_a, vecto_b)
    length_a = math.sqrt(sum(vecto_a[i]**2 for i in range(len(vecto_a))))
    length_b = math.sqrt(sum(vecto_b[i]**2 for i in range(len(vecto_b))))
    if length_a == 0 or length_b == 0:
        raise ValueError("Cosine similarity không xác định với vector 0")

    return vecto_dot / (length_a * length_b)


def exchange_to_json(file_name):
    embeddings = {}
    with open (file_name, 'r', encoding = 'utf-8') as fp:
        lines = [line.strip() for line in fp if line.strip()]
        for i in range(0, len(lines), 2):
            name = lines[i]
            vector = json.loads(lines[i+1])
            embeddings[name] = vector
    return embeddings


if __name__ == "__main__":
    json_embedding = exchange_to_json(file_name)
    name = list(json_embedding.keys())
    for i in range(0, len(name)):
        for j in range(i+1, len(name)):
            name_A = name[i]
            name_B = name[j]
            print(f"Cosin similarity: {name_A} - {name_B}: ",cosine_simularity(json_embedding[name_A], json_embedding[name_B]))



#gio toi muon chuan hoa PCA bang tay cho 5 vecto nay va tinh cosine lai de so sanh voi chung nua.
# Van can cai tien code, de khong bi cham.abs
    # thay 2 vong for bang 1 phep nhan ma tran (tinh cosine similarity.)


    

    

        
