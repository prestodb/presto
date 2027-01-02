#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     http://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.
#

import os
import re
import sys
from pathlib import Path

sys.dont_write_bytecode = True

SPHINX_DIR = Path(__file__).resolve().parent
REPO_URL = "https://github.com/prestodb/presto"

sys.path.insert(0, str(SPHINX_DIR / "ext"))


def get_version():
    if presto_version := os.environ.get("PRESTO_VERSION", "").strip():
        return presto_version
    pom = (SPHINX_DIR.parents[2] / "pom.xml").read_text()
    if match := re.search(r"<artifactId>presto-root</artifactId>\s*<version>([^<]+)</version>", pom):
        return match.group(1).strip()
    raise ValueError("Could not determine Presto version!")


# -- Project information -------------------------------------------------------

project = "Presto"
author = "" # Leave blank to avoid Sphinx's default "Author name not set"
copyright = "The Presto Foundation. All rights reserved. Presto is a registered trademark of LF Projects, LLC"
version = get_version()
release = version

# -- General configuration -----------------------------------------------------

needs_sphinx = "9.2.0"

templates_path = ["_templates"]

primary_domain = "js" # Use the JS domain so unprefixed ".. function::" directives accept SQL/HTTP signatures
highlight_language = "sql"

rst_epilog = f"""
.. |presto_server_release| replace:: ``presto-server-{release}``
.. |presto_router_release| replace:: ``presto-router-{release}``
.. |presto_flight_shim_release| replace:: ``presto-flight-shim-{release}``
"""

# -- Extension configuration ---------------------------------------------------

extensions = [
    "sphinx.ext.autosectionlabel",
    "sphinx.ext.extlinks",
    "sphinx_immaterial",
    "download",
]

autosectionlabel_prefix_document = True

extlinks = {
    "issue": (f"{REPO_URL}/issues/%s", "#%s"),
    "pr": (f"{REPO_URL}/pull/%s", "#%s"),
}

object_description_options = [
    (
        "js:.*",
        {
            "toc_icon_class": None,
            "include_fields_in_toc": False,
        },
    ),
]

# -- Options for HTML output ---------------------------------------------------

html_theme = "sphinx_immaterial"
html_title = f"{project} {release} Documentation"
html_logo = "images/logo.png"
html_favicon = "images/favicon.ico"
html_show_sphinx = False
html_copy_source = False

html_theme_options = {
    "repo_url": REPO_URL,
    "repo_name": project,
    "edit_uri": "blob/master/presto-docs/src/main/sphinx",
    "features": [
        "toc.follow",
        "toc.sticky",
        "content.code.copy",
    ],
    "palette": [
        {
            "media": "(prefers-color-scheme: light)",
            "scheme": "default",
            "primary": "black",
            "accent": "cyan",
            "toggle": {
                "icon": "material/toggle-switch-off-outline",
                "name": "Switch to dark mode",
            },
        },
        {
            "media": "(prefers-color-scheme: dark)",
            "scheme": "slate",
            "primary": "light-blue",
            "accent": "deep-orange",
            "toggle": {
                "icon": "material/toggle-switch",
                "name": "Switch to light mode",
            },
        },
    ],
    "social": [
        {
            "icon": "fontawesome/brands/github",
            "link": REPO_URL,
        },
    ],
    "analytics": {
        "provider": "google",
        "property": "G-K7GB6F0LBZ",
    },
}

# -- Options for LaTeX output --------------------------------------------------

# "xelatex" natively supports Unicode
latex_engine = "xelatex"
