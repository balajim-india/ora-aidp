"""AIDP Job Utils - Replacement for dbutils.jobs"""
import os, json

class TaskValues:
    def __init__(self):
        self._values = {}
        self._file = os.environ.get("AIDP_TASK_VALUES_FILE", "/tmp/aidp_task_values.json")
        if os.path.exists(self._file):
            with open(self._file) as f:
                self._values = json.load(f)

    def _save(self):
        with open(self._file, 'w') as f:
            json.dump(self._values, f)

    def set(self, key: str, value) -> bool:
        self._values[key] = value
        self._save()
        return True

    def get(self, taskKey: str = "", key: str = "", default=None, debugValue=None):
        full_key = f"{taskKey}.{key}" if taskKey else key
        if full_key in self._values:
            return self._values[full_key]
        if key in self._values:
            return self._values[key]
        if default is not None:
            return default
        if debugValue is not None:
            return debugValue
        raise ValueError(f"Task value not found: {full_key}")

class AIDPJobUtils:
    def __init__(self):
        self.taskValues = TaskValues()
    def help(self, method=None):
        print("dbutils.jobs - AIDP Job Utils")
        print("  taskValues.set(key, value) - Set task value")
        print("  taskValues.get(taskKey, key, default, debugValue) - Get task value")
