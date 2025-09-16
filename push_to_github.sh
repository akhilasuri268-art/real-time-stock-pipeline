#!/bin/bash

echo "🚀 Pushing Real-Time Stock Pipeline to GitHub..."

# Make sure you replace YOUR_USERNAME with your actual GitHub username
read -p "Enter your GitHub username: " GITHUB_USERNAME

if [ -z "$GITHUB_USERNAME" ]; then
    echo "❌ GitHub username is required!"
    exit 1
fi

echo "📡 Adding GitHub remote..."
git remote add origin https://github.com/$GITHUB_USERNAME/real-time-stock-pipeline.git

echo "🌟 Setting main branch..."
git branch -M main

echo "⬆️ Pushing to GitHub..."
git push -u origin main

if [ $? -eq 0 ]; then
    echo "✅ Successfully pushed to GitHub!"
    echo ""
    echo "🔗 Your repository is now available at:"
    echo "   https://github.com/$GITHUB_USERNAME/real-time-stock-pipeline"
    echo ""
    echo "🎯 Next steps:"
    echo "1. Go to your GitHub repository"
    echo "2. Add repository topics: data-engineering, real-time, kafka, python, docker, streamlit"
    echo "3. Enable GitHub Pages in Settings → Pages"
    echo "4. Star your own repo to show it's production-ready! ⭐"
else
    echo "❌ Failed to push to GitHub"
    echo "💡 Make sure:"
    echo "   - You've created the repository on GitHub"
    echo "   - The repository name is exactly: real-time-stock-pipeline"
    echo "   - You have push access to the repository"
fi