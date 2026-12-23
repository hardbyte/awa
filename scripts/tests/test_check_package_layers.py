import importlib.util
import tempfile
from pathlib import Path
import unittest


spec = importlib.util.spec_from_file_location(
    "check_package_layers", Path(__file__).parents[1] / "check-package-layers.py"
)
module = importlib.util.module_from_spec(spec)
spec.loader.exec_module(module)

LAYERS = [("low", ["low"]), ("middle", ["middle", "beside"]), ("high", ["high"])]


def crate(name, body=""):
    return f'[package]\nname = "{name}"\n{body}'


class PackageLayerTests(unittest.TestCase):
    def check(self, overrides):
        files = {f"{n}/Cargo.toml": crate(n) for n in ["low", "middle", "beside", "high"]}
        files.update(overrides)
        with tempfile.TemporaryDirectory() as directory:
            for name, text in files.items():
                path = Path(directory, name)
                path.parent.mkdir(parents=True, exist_ok=True)
                path.write_text(text)
            return module.findings(Path(directory), LAYERS)

    def assert_inverts(self, overrides, *parts):
        problems = self.check(overrides)
        self.assertEqual(len(problems), 1, problems)
        for part in parts:
            self.assertIn(part, problems[0])

    def test_downward_and_external_dependencies(self):
        body = '[dependencies]\nlow = "1"\nserde = "1"\n[dev-dependencies]\nmiddle = "1"'
        self.assertEqual(self.check({"high/Cargo.toml": crate("high", body)}), [])

    def test_upward_dependency_in_every_cargo_table(self):
        for table in [
            "dependencies",
            "dev-dependencies",
            "build-dependencies",
            "target.'cfg(unix)'.dependencies",
        ]:
            with self.subTest(table):
                body = f'[{table}]\nhigh = {{ path = "../high" }}'
                self.assert_inverts({"low/Cargo.toml": crate("low", body)}, "low", "high")

    def test_same_layer_and_self_dependency(self):
        for dependency in ["beside", "middle"]:
            with self.subTest(dependency):
                body = f'[dev-dependencies]\n{dependency} = "1"'
                self.assert_inverts({"middle/Cargo.toml": crate("middle", body)}, dependency)

    def test_renamed_dependencies(self):
        body = '[dependencies]\nalias = { package = "high", path = "../high" }'
        self.assert_inverts({"low/Cargo.toml": crate("low", body)}, "high")
        self.assert_inverts(
            {
                "Cargo.toml": '[workspace.dependencies]\nalias = { package = "high", version = "1" }',
                "low/Cargo.toml": crate("low", "[dependencies]\nalias.workspace = true"),
            },
            "high",
        )

    def test_dependency_inherited_from_a_nested_workspace(self):
        body = (
            "[dev-dependencies]\nalias.workspace = true\n"
            '[workspace.dependencies]\nalias = { package = "high", path = "../high" }'
        )
        self.assert_inverts(
            {"Cargo.toml": "[workspace]", "low/Cargo.toml": crate("low", body)}, "high"
        )

    def test_python_dependencies(self):
        project = '[project]\nname = "Low"\n'
        for body in [
            'dependencies = ["high>=1"]',
            '[project.optional-dependencies]\nui = ["High[x]==1; python_version > \'3\'"]',
            '[dependency-groups]\nother = []\ndev = [{include-group = "other"}, "high"]',
            '[build-system]\nrequires = ["high"]',
        ]:
            with self.subTest(body):
                self.assert_inverts({"low/pyproject.toml": project + body}, "low", "high")

    def test_package_without_a_layer(self):
        self.assert_inverts({"new/Cargo.toml": crate("new")}, "new has no layer")

    def test_layer_without_a_package(self):
        self.assert_inverts({"high/Cargo.toml": "[workspace]"}, "high, which has no manifest")

    def test_directories_without_packages_are_ignored(self):
        for path in ["target/package/new", "correctness/new"]:
            with self.subTest(path):
                self.assertEqual(self.check({f"{path}/Cargo.toml": crate("new")}), [])
        self.assert_inverts({"low/docs/Cargo.toml": crate("new")}, "new has no layer")

    def test_repository(self):
        self.assertEqual(module.findings(Path(__file__).parents[2]), [])


if __name__ == "__main__":
    unittest.main()
