# formem 的 nix 打包入口:打包细节归项目自己维护,nixos 仓只 import 它,
# 再与 ReMe 依赖合并进同一个 venv(见 ~/.config/nixos/pkgs/reme/package.nix)。
#
# 用法:
#   formem = import (formemSrc + "/nix/package.nix") { inherit pkgs python313; };
#
# 说明:
# - 仓库是 sha256 git 格式,Nix 的 github:/git+/tarball flake 输入都按 sha1
#   解析,所以 nixos 侧用 tarball 源 + import,而不是 flake 输入。
# - pyproject.nix 的 venv 解析器从 passthru.dependencies 读 attrset,而 nixpkgs
#   的 buildPythonPackage 用 list 记录传播依赖;外层包装只换解析器看到的那一面,
#   不改包内容。
{pkgs, python ? pkgs.python313}:
let
  version = (builtins.fromTOML (builtins.readFile ../pyproject.toml)).project.version;
  package = python.pkgs.buildPythonPackage {
    pname = "formem";
    inherit version;
    src = ../.;
    pyproject = true;
    build-system = [python.pkgs.hatchling];
    # 运行时依赖(reme-ai)由合并后的 venv 提供,不在构建期检查。
    dontCheckRuntimeDeps = true;
  };
in
  pkgs.runCommand "formem-${version}" {
    passthru = {
      dependencies = {};
      optional-dependencies = {};
      dependency-groups = {};
    };
  } ''
    mkdir -p $out
    cp -a ${package}/. $out/
  ''
