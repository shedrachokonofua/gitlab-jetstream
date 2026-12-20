{
  description = "gitlab-jetstream: Unified GitLab event stream (PG logical replication + Registry -> NATS JetStream)";

  inputs = {
    nixpkgs.url = "github:NixOS/nixpkgs/nixos-unstable";
    flake-utils.url = "github:numtide/flake-utils";
  };

  outputs = { self, nixpkgs, flake-utils }:
    flake-utils.lib.eachDefaultSystem (system:
      let
        pkgs = nixpkgs.legacyPackages.${system};
      in
      {
        devShells.default = pkgs.mkShell {
          packages = with pkgs; [
            go
            golangci-lint
            go-task
            natscli
            nats-server
            postgresql_17
          ];

          shellHook = ''
            export GOTOOLCHAIN=local
          '';
        };
      });
}
