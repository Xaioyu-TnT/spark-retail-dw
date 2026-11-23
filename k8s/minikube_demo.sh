#!/usr/bin/env bash
# K8s 实操（半天）：minikube 上把 Deployment / Service / ConfigMap / Secret / YAML / 排障走一遍
#
# 跑法（在 Ubuntu 虚拟机里，不是 Windows）：
#   bash ~/bigdata/k8s/minikube_demo.sh 2>&1 | tee ~/k8s_demo.log
#
# 目的不是学 K8s，是让面试官问「你用过 K8s 吗」时，你能说：
#   「在 Minikube 上部署过 Deployment + Service + ConfigMap，用 get pods / describe / logs
#     排过 ImagePullBackOff 和 Pod 起不来的问题。」
#
# 4C8G 的机器跑得动，minikube 限 2 核 2.5G。

set -u

say() { printf '\n\033[36m=== %s ===\033[0m\n' "$*"; }
run() { echo "\$ $*"; eval "$@"; }

# ---------------------------------------------------------------- 0 前置检查
say "0. 前置检查"
run "docker ps >/dev/null 2>&1 && echo 'Docker 在跑' || { echo 'Docker 没起，先 docker start'; exit 1; }"
run "free -h | head -2"
run "df -h ~ | tail -1"

# ---------------------------------------------------------------- 1 装工具
say "1. 安装 minikube 与 kubectl（已装会跳过）"
if ! command -v minikube >/dev/null 2>&1; then
  run "curl -fsSL -o /tmp/minikube https://storage.googleapis.com/minikube/releases/latest/minikube-linux-amd64"
  run "sudo install /tmp/minikube /usr/local/bin/minikube"
fi
if ! command -v kubectl >/dev/null 2>&1; then
  run "curl -fsSL -o /tmp/kubectl https://dl.k8s.io/release/\$(curl -fsSL https://dl.k8s.io/release/stable.txt)/bin/linux/amd64/kubectl"
  run "sudo install /tmp/kubectl /usr/local/bin/kubectl"
fi
run "minikube version | head -1; kubectl version --client=true | head -1"

# ---------------------------------------------------------------- 2 起集群
say "2. 起集群（第一次要拉镜像，3-5 分钟，别中断）"
run "minikube start --driver=docker --cpus=2 --memory=2500m --force"
run "kubectl get nodes -o wide"

# ---------------------------------------------------------------- 3 部署
say "3. 部署一个 Deployment，看 Pod 从 ContainerCreating 变 Running"
run "kubectl create deployment nginx --image=nginx:1.25 --replicas=2"
run "kubectl get pods -o wide"
run "kubectl get deployment nginx"

say "3.1 三个最常用的排查命令（面试就问这个）"
run "POD=\$(kubectl get pods -l app=nginx -o jsonpath='{.items[0].metadata.name}')"
run "kubectl describe pod \$POD | tail -15"
run "kubectl logs \$POD | tail -5"

# ---------------------------------------------------------------- 4 Service
say "4. Service：把 Deployment 暴露出来"
run "kubectl expose deployment nginx --port=80 --target-port=80 --type=NodePort --name=nginx-svc"
run "kubectl get svc nginx-svc"
run "minikube service nginx-svc --url 2>/dev/null || echo '（拿不到 URL 不影响，NodePort 已建）'"

# ---------------------------------------------------------------- 5 配置
say "5. ConfigMap 与 Secret（配置和代码分离，JD 里点名的对象）"
run "kubectl create configmap demo-config --from-literal=ENV=dev --from-literal=OWNER=xingyu"
run "kubectl get configmap demo-config -o yaml | head -20"
run "kubectl create secret generic demo-secret --from-literal=password=123456"
run "kubectl get secret demo-secret -o jsonpath='{.data.password}' | base64 -d; echo"

# ---------------------------------------------------------------- 6 写 YAML
say "6. 手写一个 YAML 并 apply（JD 要求能读写 YAML）"
cat > /tmp/pod-with-config.yaml <<'YAML'
apiVersion: v1
kind: Pod
metadata:
  name: demo-pod
  labels:
    app: demo
spec:
  containers:
    - name: busybox
      image: busybox:1.36
      command: ["sh", "-c", "echo ENV=$ENV; sleep 3600"]
      env:
        - name: ENV
          valueFrom:
            configMapKeyRef:
              name: demo-config
              key: ENV
YAML
run "kubectl apply -f /tmp/pod-with-config.yaml"
run "kubectl get pod demo-pod"
run "kubectl logs demo-pod"

# ---------------------------------------------------------------- 7 故意制造故障
say "7. 故障注入：镜像写错会怎样（ImagePullBackOff 长这样）"
run "kubectl create deployment broken --image=nginx:not-a-real-tag"
sleep 15
run "kubectl get pods -l app=broken"
run "kubectl describe pod \$(kubectl get pods -l app=broken -o jsonpath='{.items[0].metadata.name}') | grep -A3 -i 'events\|failed'"
echo "→ 面试口径：Pod 起不来先看 describe 的 Events，ImagePullBackOff 是镜像名/仓库权限，"
echo "  CrashLoopBackOff 是容器起来又挂（看 logs），Pending 是资源不够或调度约束。"

# ---------------------------------------------------------------- 8 清理
say "8. 清理（4C8G 别一直挂着集群）"
run "kubectl delete deployment broken --ignore-not-found"
run "kubectl delete pod demo-pod --ignore-not-found"
run "kubectl delete svc nginx-svc --ignore-not-found"
run "kubectl delete deployment nginx --ignore-not-found"
run "kubectl get all"
echo "→ 想彻底释放内存：minikube stop（保留）或 minikube delete（删掉）"

say "完成。要记下来的三件事"
cat <<'TXT'
1. 一个应用最小上线 = Deployment（管副本）+ Service（给访问入口）+ ConfigMap/Secret（给配置）
2. 排障三板斧：kubectl get pods（状态）→ describe（Events）→ logs（容器输出）
3. 三种起不来：ImagePullBackOff（镜像）、CrashLoopBackOff（程序）、Pending（资源/调度）
TXT
