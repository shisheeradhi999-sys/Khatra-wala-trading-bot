"""Export only numerical tree splits and weights for inference without the training runtime."""

import json

import numpy as np


def compact_tree(node):
    if "leaf_value" in node:
        return node["leaf_value"]
    if node["decision_type"] != "<=":
        raise ValueError("Unsupported LightGBM split")
    return [
        node["split_feature"],
        node["threshold"],
        compact_tree(node["left_child"]),
        compact_tree(node["right_child"]),
    ]


def x_tree(node):
    if "leaf" in node:
        return node["leaf"]
    children = {c["nodeid"]: c for c in node["children"]}
    return [
        int(node["split"][1:]),
        float(np.float32(node["split_condition"])),
        x_tree(children[node["yes"]]),
        x_tree(children[node["no"]]),
    ]


def export(model, name, folder):
    if name.startswith("logistic"):
        scaler, reg = model.steps[0][1], model.steps[1][1]
        coef = reg.coef_[0] / scaler.scale_
        return {
            "type": "linear",
            "intercept": float(reg.intercept_[0] - np.dot(coef, scaler.mean_)),
            "coef": coef.tolist(),
        }
    if name.startswith("catboost"):
        path = folder / (name + ".json")
        model.save_model(str(path), format="json")
        obj = json.loads(path.read_text())
        return {
            "type": "oblivious",
            "scale": obj["scale_and_bias"][0],
            "bias": obj["scale_and_bias"][1][0],
            "trees": [
                [[[s["float_feature_index"], s["border"]] for s in t["splits"]], t["leaf_values"]]
                for t in obj["oblivious_trees"]
            ],
        }
    if name.startswith("xgboost"):
        booster = model.get_booster()
        base = json.loads(booster.save_config())["learner"]["learner_model_param"]["base_score"]
        p = float(base.strip("[]"))
        return {
            "type": "forest",
            "strict": True,
            "bias": float(np.log(p / (1 - p))),
            "trees": [x_tree(json.loads(t)) for t in booster.get_dump(dump_format="json")],
        }
    return {
        "type": "forest",
        "strict": False,
        "bias": 0.0,
        "trees": [
            compact_tree(t["tree_structure"]) for t in model.booster_.dump_model()["tree_info"]
        ],
    }
