{ pkgs, lib, ... }:
let
  python_version = lib.fileContents ./.python-version;
in
{
  languages.python.version = python_version;
  languages.python.uv.sync = { enable = true; allGroups = true; };

  # tpl.python = {
  #   linkVenv.enable = true;
  #   nvidia.enable = false;
  #   gl.enable = false;
  #   extraRuntimeLibs = with pkgs; [ ];
  #   extraContainerLibs = with pkgs; [ ];
  # };
}
