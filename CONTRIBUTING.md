# Contributing to Real-Time Stock Analytics Pipeline

Thank you for your interest in contributing! This document provides guidelines for contributing to the project.

## 🚀 Getting Started

### Prerequisites
- Python 3.9+
- Docker and Docker Compose
- Git

### Development Setup
1. Fork the repository
2. Clone your fork:
   ```bash
   git clone https://github.com/YOUR_USERNAME/real-time-stock-pipeline.git
   cd real-time-stock-pipeline
   ```
3. Set up development environment:
   ```bash
   ./scripts/setup.sh
   ```

## 📝 Development Guidelines

### Code Style
- Follow PEP 8 Python style guidelines
- Use Black for code formatting: `black src/`
- Use type hints where appropriate
- Write descriptive docstrings

### Testing
- Write tests for new features
- Run tests before submitting: `python test_pipeline.py`
- Ensure all CI checks pass

### Commit Messages
- Use clear, descriptive commit messages
- Format: `type(scope): description`
- Examples:
  - `feat(ingestion): add new data source`
  - `fix(processing): handle null values`
  - `docs: update setup instructions`

## 🔄 Pull Request Process

1. Create a feature branch: `git checkout -b feature/your-feature`
2. Make your changes
3. Run tests and linting
4. Commit your changes
5. Push to your fork
6. Create a Pull Request

### PR Requirements
- [ ] Tests pass
- [ ] Code is formatted with Black
- [ ] Documentation updated if needed
- [ ] No merge conflicts

## 🐛 Bug Reports

When reporting bugs, please include:
- Description of the issue
- Steps to reproduce
- Expected vs actual behavior
- Environment details (OS, Python version, etc.)
- Error logs if applicable

## 💡 Feature Requests

For new features:
- Describe the feature and use case
- Explain why it would be valuable
- Consider implementation complexity
- Be open to discussion and feedback

## 📚 Documentation

- Update README.md for significant changes
- Add docstrings to new functions/classes
- Update configuration examples if needed
- Consider adding examples for new features

## 🏗️ Architecture Guidelines

### Adding New Components
- Follow existing patterns and structure
- Use dependency injection where appropriate
- Add proper error handling and logging
- Include monitoring metrics if applicable

### Database Changes
- Create migration scripts if needed
- Update data models appropriately
- Consider backward compatibility

### API Changes
- Maintain backward compatibility when possible
- Document breaking changes clearly
- Update integration tests

## 🔧 Development Tools

### Useful Commands
```bash
# Run tests
python test_pipeline.py

# Format code
black src/

# Lint code
flake8 src/

# Start development environment
./scripts/start.sh

# View logs
./scripts/logs.sh
```

### Environment Variables
Copy `.env.example` to `.env` and configure:
- API keys for data sources
- Database connections
- Service configurations

## 📊 Performance Considerations

- Profile code for performance bottlenecks
- Consider memory usage for large datasets
- Optimize database queries
- Use appropriate data structures
- Monitor resource utilization

## 🔒 Security

- Never commit API keys or secrets
- Use environment variables for sensitive data
- Validate input data
- Follow security best practices
- Run security scans: `bandit -r src/`

## 🤝 Community

- Be respectful and inclusive
- Help others learn and contribute
- Share knowledge and best practices
- Provide constructive feedback

## 📄 License

By contributing, you agree that your contributions will be licensed under the MIT License.

---

Thank you for contributing to making this project better! 🙏