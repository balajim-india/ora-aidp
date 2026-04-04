"""AIDP Credentials Utils - Replacement for dbutils.credentials"""
import os

class AIDPCredentialsUtils:
    def assumeRole(self, role: str) -> bool:
        print(f"[AIDP] assumeRole not supported. Use OCI resource/instance principal instead.")
        print(f"[AIDP] Requested role: {role}")
        os.environ["AIDP_ASSUMED_ROLE"] = role
        return True

    def showCurrentRole(self):
        return [os.environ.get("AIDP_ASSUMED_ROLE", "OCI Resource Principal")]

    def showRoles(self):
        return [os.environ.get("AIDP_ASSUMED_ROLE", "OCI Resource Principal")]

    def getServiceCredentialsProvider(self, credentialName: str):
        print(f"[AIDP] Using OCI resource principal for credential: {credentialName}")
        return None

    def help(self, method=None):
        print("dbutils.credentials - AIDP Credential Utils")
        print("  Note: Use OCI resource/instance principals on AIDP")
