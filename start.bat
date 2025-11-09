@echo off
chcp 65001 >nul
echo ====================================
echo 实时电商欺诈检测系统 - 启动脚本
echo ====================================
echo.

echo [1/4] 启动 Docker 基础设施...
docker-compose up -d
timeout /t 10 /nobreak >nul

echo.
echo [2/4] 检查服务状态...
docker-compose ps

echo.
echo [3/4] 等待服务就绪...
timeout /t 15 /nobreak >nul

echo.
echo [4/4] 安装 Python 依赖...
cd data-generator
pip install -q -r requirements.txt

echo.
echo ====================================
echo ✅ 启动完成！
echo ====================================
echo.
echo 📊 Dashboard: http://localhost:8082
echo 📈 Flink UI: http://localhost:8081
echo 📮 Kafka UI: http://localhost:8080
echo.
echo 📝 下一步：
echo    1. 运行: cd data-generator ^&^& python generator.py
echo    2. 编译Flink: cd ..\flink-job ^&^& mvn clean package
echo    3. 提交作业到 Flink UI
echo.
pause



