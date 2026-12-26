#!/bin/bash
# 单节点 Kubernetes：kubeadm + containerd 2.x + 官方 bridge CNI，只依赖上游官方组件。
# 面向没有 systemd 的容器/沙箱（root 运行）；有 systemd 的主机请按官方文档用包管理器安装。
# 可重复执行：已完成的步骤会跳过，也会重新拉起没在运行的 containerd 和 kubelet
set -euo pipefail
K8S_VERSION=${K8S_VERSION:-v1.37.1}
CNI_VERSION=${CNI_VERSION:-v1.7.1}
CRICTL_VERSION=${CRICTL_VERSION:-v1.34.0}
POD_CIDR=10.244.0.0/16
NODE_IP=${NODE_IP:-$(hostname -I | awk '{print $1}')}
export NO_PROXY="${NO_PROXY:-},$NODE_IP,10.96.0.0/12,$POD_CIDR"; export no_proxy=$NO_PROXY
export KUBECONFIG=/etc/kubernetes/admin.conf

# 1. 二进制（已是目标版本则跳过）
if [ "$(kubelet --version 2>/dev/null)" != "Kubernetes $K8S_VERSION" ]; then
  for b in kubeadm kubelet kubectl; do
    curl -fsSL -o /usr/local/bin/$b "https://dl.k8s.io/release/$K8S_VERSION/bin/linux/amd64/$b" &
  done
  wait; chmod +x /usr/local/bin/kube{adm,let,ctl}
fi
if [ ! -x /opt/cni/bin/bridge ]; then
  mkdir -p /opt/cni/bin
  curl -fsSL "https://github.com/containernetworking/plugins/releases/download/$CNI_VERSION/cni-plugins-linux-amd64-$CNI_VERSION.tgz" | tar xz -C /opt/cni/bin
fi
command -v crictl >/dev/null || curl -fsSL "https://github.com/kubernetes-sigs/cri-tools/releases/download/$CRICTL_VERSION/crictl-$CRICTL_VERSION-linux-amd64.tar.gz" | tar xz -C /usr/local/bin
command -v conntrack >/dev/null || { apt-get update -qq; apt-get install -y -qq conntrack; }
echo 'runtime-endpoint: unix:///run/containerd/containerd.sock' > /etc/crictl.yaml
sysctl -qw net.ipv4.ip_forward=1 net.bridge.bridge-nf-call-iptables=1

# 2. 单节点不需要跨节点网络，官方 bridge 插件就够了
mkdir -p /etc/cni/net.d
cat > /etc/cni/net.d/10-bridge.conflist <<EOT
{"cniVersion":"1.0.0","name":"bridge","plugins":[
  {"type":"bridge","bridge":"cni0","isGateway":true,"ipMasq":true,"hairpinMode":true,
   "ipam":{"type":"host-local","ranges":[[{"subnet":"$POD_CIDR"}]],"routes":[{"dst":"0.0.0.0/0"}]}},
  {"type":"portmap","capabilities":{"portMappings":true}}]}
EOT

# 同机装了 Docker 时 FORWARD 默认是 DROP，会丢掉 Pod 间流量
for d in -s -d; do
  iptables -C FORWARD $d $POD_CIDR -j ACCEPT 2>/dev/null || iptables -I FORWARD $d $POD_CIDR -j ACCEPT
done

# 3. containerd：restrict_oom_score_adj 让没有 CAP_SYS_RESOURCE 的环境也能创建 Pod
if [ ! -S /run/containerd/containerd.sock ] || ! crictl version >/dev/null 2>&1; then
  mkdir -p /etc/containerd
  containerd config default | sed 's/restrict_oom_score_adj = false/restrict_oom_score_adj = true/' > /etc/containerd/k8s.toml
  setsid nohup containerd --config /etc/containerd/k8s.toml >/var/log/containerd.log 2>&1 </dev/null &
  timeout 30 sh -c 'until crictl version >/dev/null 2>&1; do sleep 1; done'
fi

# 4. kubelet：等 kubeadm 写出配置后启动，退出后自动重启（代替 systemd）
if ! pgrep -x kubelet >/dev/null; then
  setsid nohup bash -c '
    while :; do
      if [ -f /var/lib/kubelet/config.yaml ] && [ -f /var/lib/kubelet/kubeadm-flags.env ]; then
        . /var/lib/kubelet/kubeadm-flags.env
        kubelet --bootstrap-kubeconfig=/etc/kubernetes/bootstrap-kubelet.conf --kubeconfig=/etc/kubernetes/kubelet.conf \
          --config=/var/lib/kubelet/config.yaml $KUBELET_KUBEADM_ARGS
      fi
      sleep 1
    done' >/var/log/kubelet.log 2>&1 </dev/null &
fi

# 5. 初始化
if [ ! -f /etc/kubernetes/admin.conf ]; then
  cat > /tmp/kubeadm.yaml <<EOT
apiVersion: kubeadm.k8s.io/v1beta4
kind: InitConfiguration
localAPIEndpoint: { advertiseAddress: $NODE_IP }
nodeRegistration: { taints: [] }
---
apiVersion: kubeadm.k8s.io/v1beta4
kind: ClusterConfiguration
kubernetesVersion: $K8S_VERSION
networking: { podSubnet: $POD_CIDR }
---
apiVersion: kubelet.config.k8s.io/v1beta1
kind: KubeletConfiguration
cgroupDriver: cgroupfs
failCgroupV1: false     # 仅 cgroup v1 主机需要
failSwapOn: false
oomScoreAdj: 0
# 沙箱里读不到真实的磁盘容量，会误报 disk-pressure
evictionHard:
  memory.available: 100Mi
  nodefs.available: "0%"
  nodefs.inodesFree: "0%"
  imagefs.available: "0%"
  imagefs.inodesFree: "0%"
EOT
  kubeadm init --config /tmp/kubeadm.yaml --ignore-preflight-errors=SystemVerification,Swap
fi

timeout 120 sh -c 'until kubectl get --raw /readyz >/dev/null 2>&1; do sleep 1; done'
kubectl wait --for=condition=Ready node --all --timeout=120s
kubectl -n kube-system rollout status deploy/coredns --timeout=120s
kubectl get nodes -o wide
echo "export KUBECONFIG=$KUBECONFIG NO_PROXY=\$NO_PROXY,$NODE_IP"
